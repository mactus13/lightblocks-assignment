package parser

import "testing"

func TestParse(t *testing.T) {
	cases := []string{
		"addItem('a','1')",
		"deleteItem('a')",
		"getItem('a')",
		"getAllItems()",
		`{"op":"getItem","key":"x","response_file":"x.txt"}`,
	}
	for _, c := range cases {
		if _, err := ParseLine(c); err != nil {
			t.Fatalf("failed to parse %q: %v", c, err)
		}
	}
}
