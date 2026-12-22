package pipeline

import "strings"

// Credit-card detection.
//
// A plain regex for 13–19 digits has two problems:
//   - false positives: millisecond epoch timestamps (13 digits) and numeric
//     IDs pass a Luhn check about 10% of the time;
//   - false negatives: a regex scans left-to-right, so a stray digit before
//     a real card ("5 4111 1111 1111 1111") makes it match the wrong window,
//     fail validation, and skip past the real card.
//
// Instead we find each run of digits joined by single spaces or dashes and
// test every window that starts and ends on a group boundary. A window
// counts as a card only if its length and issuer prefix (IIN) are
// plausible AND it passes the Luhn checksum.

const (
	minCardDigits = 12
	maxCardDigits = 19
)

// luhnValid reports whether digits (ASCII '0'-'9' only) pass the Luhn check.
func luhnValid(digits string) bool {
	if len(digits) < 2 {
		return false
	}
	sum := 0
	double := false
	for i := len(digits) - 1; i >= 0; i-- {
		d := int(digits[i] - '0')
		if d < 0 || d > 9 {
			return false
		}
		if double {
			d *= 2
			if d > 9 {
				d -= 9
			}
		}
		sum += d
		double = !double
	}
	return sum%10 == 0
}

// plausibleCard checks length and issuer identification number ranges of
// the major networks, then Luhn. Rejects all-identical digits.
func plausibleCard(d string) bool {
	n := len(d)
	if n < minCardDigits || n > maxCardDigits {
		return false
	}
	if strings.Count(d, d[:1]) == n {
		return false
	}
	p := func(k int) int { // numeric value of the first k digits
		v := 0
		for i := 0; i < k && i < n; i++ {
			v = v*10 + int(d[i]-'0')
		}
		return v
	}
	ok := false
	switch {
	case d[0] == '4': // Visa
		ok = n == 13 || n == 16 || n == 19
	case p(2) >= 51 && p(2) <= 55, p(4) >= 2221 && p(4) <= 2720: // Mastercard
		ok = n == 16
	case p(2) == 34 || p(2) == 37: // Amex
		ok = n == 15
	case p(4) == 6011, p(3) >= 644 && p(3) <= 649, p(2) == 65: // Discover
		ok = n >= 16 && n <= 19
	case p(4) >= 3528 && p(4) <= 3589: // JCB
		ok = n >= 16 && n <= 19
	case p(3) >= 300 && p(3) <= 305, p(2) == 36, p(2) == 38, p(2) == 39: // Diners
		ok = n >= 14 && n <= 19
	case p(2) == 62: // UnionPay
		ok = n >= 16 && n <= 19
	case p(2) == 50, p(2) >= 56 && p(2) <= 69: // Maestro
		ok = n >= 12 && n <= 19
	}
	return ok && luhnValid(d)
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// runDigits returns the end offset and digit count of the separator-joined
// digit run starting at i, without allocating.
func runDigits(s string, i int) (end, digits int) {
	j := i
	for {
		for j < len(s) && isDigit(s[j]) {
			j++
			digits++
		}
		if j+1 < len(s) && (s[j] == ' ' || s[j] == '-') && isDigit(s[j+1]) {
			j++
			continue
		}
		return j, digits
	}
}

// findCards returns [start,end) byte ranges in s that contain card numbers.
// Hot path: most strings have no long digit runs, so runs are measured
// first without allocating and only candidate runs are examined in detail.
func findCards(s string) [][2]int {
	var out [][2]int
	i := 0
	for i < len(s) {
		if !isDigit(s[i]) {
			i++
			continue
		}
		if end, digits := runDigits(s, i); digits < minCardDigits {
			i = end
			continue
		}
		// Scan one run: digit groups separated by a single ' ' or '-'.
		// groupStarts/groupEnds are byte offsets of each digit group.
		var starts, ends []int
		var digitIdx []int // cumulative digit count at each group start
		total := 0
		j := i
		for {
			gs := j
			for j < len(s) && isDigit(s[j]) {
				j++
			}
			starts = append(starts, gs)
			ends = append(ends, j)
			digitIdx = append(digitIdx, total)
			total += j - gs
			if j+1 < len(s) && (s[j] == ' ' || s[j] == '-') && isDigit(s[j+1]) {
				j++
				continue
			}
			break
		}
		runEnd := j
		if total >= minCardDigits {
			if a, b, ok := cardWindow(s, starts, ends, digitIdx); ok {
				out = append(out, [2]int{a, b})
			}
		}
		i = runEnd
	}
	return out
}

// cardWindow looks for any group-aligned window in the run that is a
// plausible card and returns the byte span covering all such windows.
func cardWindow(s string, starts, ends, digitIdx []int) (int, int, bool) {
	found := false
	lo, hi := 0, 0
	var buf [maxCardDigits]byte
	for a := range starts {
		n := 0
		for b := a; b < len(starts); b++ {
			n = digitIdx[b] + (ends[b] - starts[b]) - digitIdx[a]
			if n > maxCardDigits {
				break
			}
			if n < minCardDigits {
				continue
			}
			k := 0
			for g := a; g <= b; g++ {
				k += copy(buf[k:], s[starts[g]:ends[g]])
			}
			if plausibleCard(string(buf[:k])) {
				if !found || starts[a] < lo {
					lo = starts[a]
				}
				if !found || ends[b] > hi {
					hi = ends[b]
				}
				found = true
			}
		}
	}
	return lo, hi, found
}
