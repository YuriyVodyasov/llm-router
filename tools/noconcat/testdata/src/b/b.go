package b

import "strconv"

// Flagged: literal slices that receive appends below.
func flaggedFilters() (string, int) {
	filters := []string{"team_id = ?"} // want `slice "filters" is declared as a literal but appended to below`
	args := []any{0}                   // want `slice "args" is declared as a literal but appended to below`

	if len(filters) > 0 {
		filters = append(filters, "status = ?")
		args = append(args, 1)
	}

	parts := []string{"base", "where", "limit"} // want `slice "parts" is declared as a literal but appended to below`
	parts = append(parts, "offset")

	empty := []string{} // want `slice "empty" is declared as a literal but appended to below`
	empty = append(empty, "x")

	return parts[0] + strconv.Itoa(len(args)) + empty[0], len(filters)
}

// Allowed: make-declared slices, read-only literals, and literals whose
// contents never change.
func allowed() ([]string, []string) {
	sized := make([]string, 0, 4)
	sized = append(sized, "a")

	readonly := []string{"fixed", "contents"}

	var grown []string

	grown = append(grown, readonly...)

	return sized, append(grown, "tail")
}

// Flagged: an uncapped make([]T, 0) that grows by appends carries no bound —
// either name the upper limit or drop the make (nil grows identically).
func flaggedMake() []string {
	acc := make([]string, 0) // want `slice "acc" starts as make\(\[\]T, 0\) and grows by appends below`
	acc = append(acc, "x")

	return acc
}

// Flagged: the same literal slice reached through a pointer.
func flaggedPointer() []string {
	p := &[]string{} // want `slice "p" is declared as a literal but appended to below`
	*p = append(*p, "y")

	return *p
}

// Flagged: a struct field initialized with a literal and grown later.
func flaggedField() []string {
	bag := struct{ tags []string }{tags: []string{"init"}} // want `slice "tags" is declared as a literal but appended to below`
	bag.tags = append(bag.tags, "more")

	return bag.tags
}

// Flagged: an inner row of a literal slice-of-slices grown through an index.
func flaggedIndex() [][]string {
	rows := [][]string{{"a"}} // want `slice "rows" is declared as a literal but appended to below`
	rows[0] = append(rows[0], "b")

	return rows
}

// Allowed: sized make and slices grown from nil or from brand-new map values —
// nothing was declared with known contents that gets reallocated later.
func allowedGrowth() (string, string) {
	sized := make([]string, 0, 2)
	sized = append(sized, "a")

	bag := struct{ hints []string }{}
	bag.hints = append(bag.hints, "grows-from-nil")

	table := map[string][]string{}
	table["fresh"] = append(table["fresh"], "first-write")

	return sized[0] + bag.hints[0], table["fresh"][0]
}
