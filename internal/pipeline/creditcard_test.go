package pipeline

import "testing"

func TestLuhn(t *testing.T) {
	for s, want := range map[string]bool{
		"4111111111111111": true,
		"4111111111111112": false,
		"79927398713":      true,
		"0":                false,
		"12a4":             false,
	} {
		if got := luhnValid(s); got != want {
			t.Errorf("luhnValid(%q) = %v", s, got)
		}
	}
}

func TestFindCards(t *testing.T) {
	cases := []struct {
		in    string
		found []string
	}{
		{"card 4111111111111111 ok", []string{"4111111111111111"}},
		{"card 4111-1111-1111-1111", []string{"4111-1111-1111-1111"}},
		{"card 4111 1111 1111 1111.", []string{"4111 1111 1111 1111"}},
		{"amex 3782 822463 10005", []string{"3782 822463 10005"}},
		// A stray digit group before the card must not hide it.
		{"5 4111 1111 1111 1111", []string{"4111 1111 1111 1111"}},
		{"qty 12 4111111111111111", []string{"4111111111111111"}},
		{"ts 1734567890123", nil},                        // epoch millis
		{"id 41111111111111111111111", nil},              // too long, no separators
		{"luhn-valid but bad IIN 1234567812345670", nil}, // no network starts with 12
		{"two 4111111111111111 and 5500000000000004", []string{"4111111111111111", "5500000000000004"}},
	}
	for _, tc := range cases {
		got := findCards(tc.in)
		if len(got) != len(tc.found) {
			t.Errorf("%q: found %d cards %v, want %v", tc.in, len(got), got, tc.found)
			continue
		}
		for i, rg := range got {
			if s := tc.in[rg[0]:rg[1]]; s != tc.found[i] {
				t.Errorf("%q: match %d = %q, want %q", tc.in, i, s, tc.found[i])
			}
		}
	}
}
