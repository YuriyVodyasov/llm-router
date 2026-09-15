package a

import "strconv"

// Flagged: string += inside every loop shape.
func flagged() string {
	s := ""
	for i := 0; i < 10; i++ {
		s += "x"    // want `string variable "s" is appended to inside a loop`
		s = s + "y" // want `string variable "s" is reassigned as s \+ \.\.\. inside a loop`
	}

	for _, part := range []string{"a"} {
		s += part // want `string variable "s" is appended to inside a loop`
	}

	n := 0
	for n < 3 {
		s = s + "z" // want `string variable "s" is reassigned as s \+ \.\.\. inside a loop`
		n++
	}

	return s
}

// Allowed: concatenation outside loops, non-string accumulators, and building
// via strings.Builder / slice append + Join.
func allowed() (string, int) {
	out := ""

	parts := make([]string, 0, 2)
	total := 0

	for i := 0; i < 5; i++ {
		prefix := "k" + strconv.Itoa(i) + ":"

		parts = append(parts, prefix)
		total += i
	}

	out = parts[0] + parts[1%len(parts)]

	return out, total
}

// Allowed: the loop assigns a fresh expression that does not reference the
// target variable itself.
func freshAssign() string {
	s := "base"

	for range []int{0} {
		v := "v"
		s = v
	}

	return s
}
