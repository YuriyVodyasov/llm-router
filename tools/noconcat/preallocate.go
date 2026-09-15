package noconcat

import (
	"go/ast"
	"go/token"
	"go/types"

	"golang.org/x/tools/go/analysis"
)

// declKind distinguishes why a slice declaration got tracked: it was written
// as a literal (or a pointer to one), or as an uncapped make([]T, 0).
type declKind uint8

const (
	kindLiteral declKind = iota
	kindMake
)

// PreallocateAnalyzer reports slices that receive append calls later in the
// same function but were declared without a capacity: slice literals around a
// known set of values, uncapped make([]T, 0) constructions, and the same
// values reached through a pointer, a struct field, or an index. A literal
// proves the author knows the contents up front, so the slice must be sized
// with make(T, 0, N) instead of growing by doubling copies on every request
// path; an uncapped make carries no information over a plain nil slice, so it
// should either carry the known upper bound or be dropped. Loop-based cases
// are additionally covered by the prealloc linter; this analyzer closes the
// if-chain, pointer, field and index gaps it cannot see.
var PreallocateAnalyzer = &analysis.Analyzer{
	Name: "preallocate",
	Doc:  "reports slice literals and uncapped makes later appended to; preallocate with make(T, 0, N)",
	Run:  runPreallocate,
}

func runPreallocate(pass *analysis.Pass) (any, error) {
	for _, file := range pass.Files {
		ast.Inspect(file, func(n ast.Node) bool {
			fn, ok := n.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				return true
			}

			checkFunc(pass, fn.Body)

			return true
		})
	}

	return nil, nil
}

type sliceDecl struct {
	node ast.Node
	obj  types.Object
	kind declKind
	name string
}

func checkFunc(pass *analysis.Pass, body *ast.BlockStmt) {
	decls := collectSliceDecls(pass, body)
	if len(decls) == 0 {
		return
	}

	reportAppends(pass, body, decls)
}

// collectSliceDecls finds slice declarations appended to lower in one
// function: `x := []T{...}`, `x := make([]T, 0)`, both through a pointer
// (`&`), and struct fields initialized to such values inside a composite
// literal (`x := T{F: []T{...}}`). Keyed by the declared object so shadowed
// names never mix.
func collectSliceDecls(pass *analysis.Pass, body *ast.BlockStmt) []sliceDecl {
	var decls []sliceDecl

	ast.Inspect(body, func(n ast.Node) bool {
		assign, ok := n.(*ast.AssignStmt)
		if !ok || assign.Tok != token.DEFINE {
			return true
		}

		for i, lhs := range assign.Lhs {
			id, ok := lhs.(*ast.Ident)
			if !ok || id.Name == "_" || i >= len(assign.Rhs) {
				continue
			}

			obj := pass.TypesInfo.ObjectOf(id)
			if obj == nil {
				continue
			}

			kind, ok := isUncappedSliceInit(pass, assign.Rhs[i])
			if !ok {
				decls = append(decls, sliceFieldDecls(pass, assign, assign.Rhs[i])...)

				continue
			}

			decls = append(decls, sliceDecl{node: assign, obj: obj, kind: kind, name: id.Name})
		}

		return true
	})

	return decls
}

// derefAddr strips leading unary & operators, so callers can classify
// `&x`, `&&x`, ... the same way as plain `x`.
func derefAddr(expr ast.Expr) ast.Expr {
	for {
		unary, ok := expr.(*ast.UnaryExpr)
		if !ok || unary.Op != token.AND {
			return expr
		}

		expr = unary.X
	}
}

// isUncappedSliceInit reports whether expr declares a slice with no backing
// array yet: a slice literal (optionally behind &), or a two-argument
// make([]T, 0) with zero capacity. It returns the matched kind.
func isUncappedSliceInit(pass *analysis.Pass, expr ast.Expr) (declKind, bool) {
	expr = derefAddr(expr)

	if lit, ok := expr.(*ast.CompositeLit); ok && isSliceTyped(pass, lit) {
		return kindLiteral, true
	}

	call, ok := expr.(*ast.CallExpr)
	if !ok || !isUncappedMake(pass, call) {
		return 0, false
	}

	return kindMake, true
}

// isUncappedMake reports a two-argument make([]T, 0): no length, no cap.
func isUncappedMake(pass *analysis.Pass, call *ast.CallExpr) bool {
	ident, ok := call.Fun.(*ast.Ident)
	if !ok || pass.TypesInfo.ObjectOf(ident) != types.Universe.Lookup("make") || len(call.Args) != 2 {
		return false
	}

	return isSliceTyped(pass, call.Args[0])
}

// sliceFieldDecls finds struct fields initialized to an uncapped slice value
// inside a composite literal (optionally behind &) — the declaration side of
// the append(foo.bar, ...) blind zone. Only keyed elements are tracked;
// positional struct literals are skipped as unreadable. Each matched field
// becomes its own decl, keyed by the field's *types.Var so the selector on
// the append side resolves to the same object.
func sliceFieldDecls(pass *analysis.Pass, node ast.Node, expr ast.Expr) []sliceDecl {
	composite, ok := derefAddr(expr).(*ast.CompositeLit)
	if !ok {
		return nil
	}

	structType, ok := compositeStruct(pass, composite)
	if !ok {
		return nil
	}

	fieldDecls := make([]sliceDecl, 0, len(composite.Elts))

	for _, element := range composite.Elts {
		keyValue, ok := element.(*ast.KeyValueExpr)
		if !ok {
			continue
		}

		key, ok := keyValue.Key.(*ast.Ident)
		if !ok {
			continue
		}

		kind, ok := isUncappedSliceInit(pass, keyValue.Value)
		if !ok {
			continue
		}

		field := lookUpField(structType, key.Name)
		if field == nil {
			continue
		}

		fieldDecls = append(fieldDecls, sliceDecl{node: node, obj: field, kind: kind, name: key.Name})
	}

	return fieldDecls
}

// compositeStruct resolves a composite literal to the struct it constructs,
// unwrapping the pointer that an address-of produces.
func compositeStruct(pass *analysis.Pass, composite *ast.CompositeLit) (*types.Struct, bool) {
	typ := pass.TypesInfo.TypeOf(composite)
	if typ == nil {
		return nil, false
	}

	if ptr, ok := typ.Underlying().(*types.Pointer); ok {
		typ = ptr.Elem()
	}

	structType, ok := typ.Underlying().(*types.Struct)

	return structType, ok
}

func isSliceTyped(pass *analysis.Pass, expr ast.Expr) bool {
	typ := pass.TypesInfo.TypeOf(expr)
	if typ == nil {
		return false
	}

	if ptr, ok := typ.Underlying().(*types.Pointer); ok {
		typ = ptr.Elem()
	}

	_, isSlice := typ.Underlying().(*types.Slice)

	return isSlice
}

func lookUpField(structType *types.Struct, name string) *types.Var {
	for field := range structType.Fields() {
		if field.Name() == name {
			return field
		}
	}

	return nil
}

// reportAppends walks the function in source order and flags the first append
// to every preallocatable slice declaration.
func reportAppends(pass *analysis.Pass, body *ast.BlockStmt, decls []sliceDecl) {
	targets := make(map[types.Object]sliceDecl, len(decls))

	for _, d := range decls {
		if _, exists := targets[d.obj]; !exists {
			targets[d.obj] = d
		}
	}

	reported := make(map[types.Object]bool, len(decls))

	ast.Inspect(body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok || len(call.Args) == 0 {
			return true
		}

		obj := appendTargetObject(pass, call)
		if obj == nil {
			return true
		}

		decl, tracked := targets[obj]
		if !tracked || reported[obj] || call.Pos() <= decl.node.End() {
			return true
		}

		reported[obj] = true

		if decl.kind == kindMake {
			pass.Reportf(
				decl.node.Pos(),
				"slice %q starts as make([]T, 0) and grows by appends below:"+
					" use make(T, 0, N) when the upper bound is known, or drop the make (a nil slice grows identically)",
				decl.name,
			)

			return true
		}

		pass.Reportf(
			decl.node.Pos(),
			"slice %q is declared as a literal but appended to below:"+
				" declare with make(T, 0, N) so appends do not reallocate",
			decl.name,
		)

		return true
	})
}

// appendTargetObject reports whether call is an invocation of the append
// builtin and resolves its first argument to the object it refers to: a plain
// variable (x), through a pointer arity (*p), through a selector
// (foo.bar → the bar field), or through an index (m[k], s[i] → the base
// variable). Transient slice expressions (append(rules[:idx], ...)) resolve
// to nothing — no stored target is preallocated there.
func appendTargetObject(pass *analysis.Pass, call *ast.CallExpr) types.Object {
	builtin, ok := call.Fun.(*ast.Ident)
	if !ok || pass.TypesInfo.ObjectOf(builtin) != types.Universe.Lookup("append") {
		return nil
	}

	target := call.Args[0]

	for {
		switch node := target.(type) {
		case *ast.StarExpr:
			target = node.X
		case *ast.IndexExpr:
			target = node.X
		case *ast.SelectorExpr:
			return pass.TypesInfo.ObjectOf(node.Sel)
		case *ast.Ident:
			return pass.TypesInfo.ObjectOf(node)
		default:
			return nil
		}
	}
}
