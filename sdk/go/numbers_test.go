package sdk

import (
	"math"
	"testing"
)

func TestNumbers(t *testing.T) {
	type result struct {
		v  any
		ok bool
	}
	no := func(zero any) result { return result{zero, false} }
	noInt, noUint, noFloat := no(int64(0)), no(uint64(0)), no(float64(0))
	for _, tc := range []struct {
		in            any
		asInt, asUint result
		asFloat       result
	}{
		{int64(3), result{int64(3), true}, result{uint64(3), true}, result{3.0, true}},
		{uint64(3), result{int64(3), true}, result{uint64(3), true}, result{3.0, true}},
		{int64(0), result{int64(0), true}, result{uint64(0), true}, result{0.0, true}},
		{int64(-1), result{int64(-1), true}, noUint, result{-1.0, true}},
		{int64(math.MinInt64), result{int64(math.MinInt64), true}, noUint, result{-math.Exp2(63), true}},
		{uint64(math.MaxInt64), result{int64(math.MaxInt64), true}, result{uint64(math.MaxInt64), true}, result{math.Exp2(63), true}},
		{uint64(math.MaxInt64) + 1, noInt, result{uint64(math.MaxInt64) + 1, true}, result{math.Exp2(63), true}},
		{uint64(math.MaxUint64), noInt, result{uint64(math.MaxUint64), true}, result{math.Exp2(64), true}},
		{3.0, noInt, noUint, result{3.0, true}},
		{float32(0.5), noInt, noUint, result{0.5, true}},
		{math.Inf(1), noInt, noUint, result{math.Inf(1), true}},
		{math.NaN(), noInt, noUint, noFloat},
		{float32(math.NaN()), noInt, noUint, noFloat},
		{"3", noInt, noUint, noFloat},
		{true, noInt, noUint, noFloat},
		{nil, noInt, noUint, noFloat},
	} {
		i, ok := Int(tc.in)
		if got := (result{i, ok}); got != tc.asInt {
			t.Errorf("Int(%T %v) = %v, want %v", tc.in, tc.in, got, tc.asInt)
		}
		u, ok := Uint(tc.in)
		if got := (result{u, ok}); got != tc.asUint {
			t.Errorf("Uint(%T %v) = %v, want %v", tc.in, tc.in, got, tc.asUint)
		}
		f, ok := Float(tc.in)
		if got := (result{f, ok}); got != tc.asFloat {
			t.Errorf("Float(%T %v) = %v, want %v", tc.in, tc.in, got, tc.asFloat)
		}
	}
}
