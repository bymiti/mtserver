package tictactoe

import "testing"

func TestBoard(t *testing.T) {
	for _, tc := range []struct {
		cells  string
		winner int
		full   bool
	}{
		{"---------", -1, false},
		{"XXX-OO---", 0, false},
		{"OX-OX-O--", 1, false},
		{"X-O-XO--X", 0, false},
		{"-XO-OXO--", 1, false},
		{"XOXXOOOXX", -1, true},
	} {
		b := newBoard()
		for i, c := range tc.cells {
			switch c {
			case 'X':
				b[i] = 0
			case 'O':
				b[i] = 1
			}
		}
		if got := b.winner(); got != tc.winner {
			t.Errorf("%s: winner %d, want %d", tc.cells, got, tc.winner)
		}
		if got := b.full(); got != tc.full {
			t.Errorf("%s: full %v, want %v", tc.cells, got, tc.full)
		}
		if got := b.String(); got != tc.cells {
			t.Errorf("String() = %s, want %s", got, tc.cells)
		}
	}
}

func TestCellOf(t *testing.T) {
	for _, tc := range []struct {
		body any
		cell int
		ok   bool
	}{
		{map[string]any{"cell": uint64(8)}, 8, true},
		{map[string]any{"cell": int64(0)}, 0, true},
		{map[string]any{"cell": uint64(9)}, 0, false},
		{map[string]any{"cell": int64(-1)}, 0, false},
		{map[string]any{"cell": "4"}, 0, false},
		{nil, 0, false},
	} {
		cell, ok := cellOf(tc.body)
		if cell != tc.cell || ok != tc.ok {
			t.Errorf("cellOf(%v) = %d, %v; want %d, %v", tc.body, cell, ok, tc.cell, tc.ok)
		}
	}
}
