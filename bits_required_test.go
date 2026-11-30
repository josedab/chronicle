package chronicle

import "testing"

func TestBitsRequired(t *testing.T) {
    tests := []struct {
        n    uint64
        want int
    }{
        {0, 1},
        {1, 1},
        {2, 2},
        {3, 2},
        {4, 3},
        {7, 3},
        {8, 4},
        {255, 8},
        {256, 9},
    }

    for _, tt := range tests {
        got := BitsRequired(tt.n)
        if got != tt.want {
            t.Fatalf("BitsRequired(%d) = %d, want %d", tt.n, got, tt.want)
        }
    }
}