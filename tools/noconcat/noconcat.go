// Package noconcat implements go/analysis analyzers for hot-path allocation
// discipline:
//
//   - noconcat: flags string self-concatenation inside loops (`s += x`,
//     `s = s + x`) — each iteration rebuilds the whole string (O(n^2));
//     strings.Builder or strings.Join must be used instead.
//   - preallocate: flags slice literals that are appended to later in the
//     same function — a literal says the author knows the contents up front,
//     so the slice must be sized with make(T, 0, N) instead of growing by
//     doubling copies on every request path.
//
// Builder guidance. A strings.Builder means "I grow this string over the
// loop" and is the correct replacement for `s += x`. Keep the builder OUTSIDE
// the loop and call String() once at the end. Recreating the builder inside
// the loop is still O(n^2): `var b strings.Builder` followed by
// `s = b.String()` per iteration copies the accumulated prefix on every
// round. If the accumulated value is never read mid-loop, collect parts into
// a slice and strings.Join once — builder and join are equivalent, so pick
// whichever reads better and never rebuild the whole string per iteration.
package noconcat

import (
	"go/ast"
	"go/token"
	"go/types"

	"golang.org/x/tools/go/analysis"
)

var Analyzer = &analysis.Analyzer{
	Name: "noconcat",
	Doc:  "reports string self-concatenation inside loops; use strings.Builder",
	Run:  run,
}

func run(pass *analysis.Pass) (any, error) {
	loops := collectLoops(pass)

	for _, file := range pass.Files {
		ast.Inspect(file, func(n ast.Node) bool {
			assign, ok := n.(*ast.AssignStmt)
			if !ok {
				return true
			}

			if !insideLoop(loops, assign) {
				return true
			}

			checkAssign(pass, assign)

			return true
		})
	}

	return nil, nil
}

func checkAssign(pass *analysis.Pass, assign *ast.AssignStmt) {
	for i, lhs := range assign.Lhs {
		id, ok := lhs.(*ast.Ident)
		if !ok || id.Name == "_" {
			continue
		}

		if !isString(pass, id) {
			continue
		}

		// Other assignment forms (:=, compound ops on numbers) cannot
		// self-concatenate strings and are not checked.
		isAppend := assign.Tok == token.ADD_ASSIGN

		switch {
		case isAppend:
			reportAppend(pass, assign, id)
		case assign.Tok == token.ASSIGN && i < len(assign.Rhs):
			checkReassign(pass, assign, id, assign.Rhs[i])
		}
	}
}

func reportAppend(pass *analysis.Pass, node ast.Node, id *ast.Ident) {
	pass.Reportf(node.Pos(),
		"string variable %q is appended to inside a loop: each += rebuilds the string (O(n^2)); use strings.Builder",
		id.Name)
}

func checkReassign(pass *analysis.Pass, assign *ast.AssignStmt, id *ast.Ident, rhs ast.Expr) {
	bin, ok := rhs.(*ast.BinaryExpr)
	if !ok || bin.Op != token.ADD {
		return
	}

	if referencesIdent(bin, pass, id) {
		pass.Reportf(
			assign.Pos(),
			"string variable %q is reassigned as %s + ... inside a loop:"+
				" each + rebuilds the string (O(n^2)); use strings.Builder",
			id.Name, id.Name,
		)
	}
}

func referencesIdent(expr ast.Expr, pass *analysis.Pass, target *ast.Ident) bool {
	found := false

	ast.Inspect(expr, func(n ast.Node) bool {
		id, ok := n.(*ast.Ident)
		if ok && pass.TypesInfo.ObjectOf(id) == pass.TypesInfo.ObjectOf(target) {
			found = true
		}

		return !found
	})

	return found
}

func isString(pass *analysis.Pass, id *ast.Ident) bool {
	typeInfo, ok := pass.TypesInfo.Types[id]
	if !ok {
		obj, ok := pass.TypesInfo.ObjectOf(id).(*types.Var)
		if !ok {
			return false
		}

		return types.Identical(obj.Type(), types.Typ[types.String])
	}

	return types.Identical(typeInfo.Type, types.Typ[types.String])
}

type span struct{ from, to token.Pos }

func collectLoops(pass *analysis.Pass) []span {
	var spans []span

	for _, file := range pass.Files {
		ast.Inspect(file, func(n ast.Node) bool {
			var body *ast.BlockStmt

			switch loop := n.(type) {
			case *ast.ForStmt:
				body = loop.Body
			case *ast.RangeStmt:
				body = loop.Body
			default:
				return true
			}

			spans = append(spans, span{from: body.Pos(), to: body.End()})

			return true
		})
	}

	return spans
}

func insideLoop(loops []span, node ast.Node) bool {
	pos := node.Pos()

	for _, s := range loops {
		if pos >= s.from && pos <= s.to {
			return true
		}
	}

	return false
}
