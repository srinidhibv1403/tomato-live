package domain

import (
	"fmt"
	"math/big"
	"strings"
)

// Money is an amount in paise. In JSON it is a plain number of rupees
// (500 or 499.5). It is parsed exactly, never through a float.
type Money int64

// MaxMoney bounds any single amount (1 crore rupees) so sums cannot overflow.
const MaxMoney Money = 1_000_000_000

func (m Money) MarshalJSON() ([]byte, error) { return []byte(m.String()), nil }

func (m Money) String() string {
	if m%100 == 0 {
		return fmt.Sprintf("%d", m/100)
	}
	return strings.TrimSuffix(fmt.Sprintf("%d.%02d", m/100, m%100), "0")
}

func (m *Money) UnmarshalJSON(b []byte) error {
	s := string(b)
	// The length cap also stops hostile exponents such as 1e999999999.
	if len(s) > 20 || strings.ContainsAny(s, "eE\"/") {
		return fmt.Errorf("amount must be a plain JSON number")
	}
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		return fmt.Errorf("amount must be a number")
	}
	r.Mul(r, big.NewRat(100, 1))
	if !r.IsInt() || !r.Num().IsInt64() {
		return fmt.Errorf("amount must have at most two decimal places")
	}
	*m = Money(r.Num().Int64())
	return nil
}
