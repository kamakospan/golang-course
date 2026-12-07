package task

import (
	"context"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// interface so tests can plug in a fake processor
// Process must stop with ctx.Err() when ctx is canceled / times out
type Processor interface {
	Validate(input string) error
	Process(ctx context.Context, input string) (TextStats, error)
}

type TextStats struct {
	Words        int
	Runes        int // chars, not bytes
	Bytes        int
	Letters      int
	Sentences    int // "..." counts as 1
	TopWord      string
	TopWordCount int
}

type TextAnalyzer struct{}

// compile error if TextAnalyzer doesn't implement Processor
var _ Processor = TextAnalyzer{}

// empty / only spaces / no letters or digits ("!!!") -> ErrInvalidInput
func (TextAnalyzer) Validate(input string) error {
	if strings.TrimSpace(input) == "" {
		return fmt.Errorf("text is empty or whitespace only: %w", ErrInvalidInput)
	}
	if strings.IndexFunc(input, isWordRune) == -1 {
		return fmt.Errorf("text has no letters or digits: %w", ErrInvalidInput)
	}
	return nil
}

func isWordRune(r rune) bool { return unicode.IsLetter(r) || unicode.IsDigit(r) }

func isSentenceEnd(r rune) bool { return r == '.' || r == '!' || r == '?' }

// check ctx every 4096 runes (every rune = too often)
const checkEvery = 4096

func (a TextAnalyzer) Process(ctx context.Context, input string) (TextStats, error) {
	if err := ctx.Err(); err != nil { // already stopped
		return TextStats{}, err
	}
	if err := a.Validate(input); err != nil {
		return TextStats{}, err
	}

	words := strings.Fields(input)
	stats := TextStats{
		Words: len(words),
		Runes: utf8.RuneCountInString(input), // len() counts bytes, cyrillic = 2 bytes
		Bytes: len(input),
	}

	prevEnd := false
	n := 0
	for _, r := range input {
		n++
		if n%checkEvery == 0 {
			if err := ctx.Err(); err != nil {
				return TextStats{}, err
			}
		}
		if unicode.IsLetter(r) {
			stats.Letters++
		}
		end := isSentenceEnd(r)
		if end && !prevEnd {
			stats.Sentences++
		}
		prevEnd = end
	}

	stats.TopWord, stats.TopWordCount = topWord(words)
	return stats, nil
}

// tie -> alphabetically first (map order is random)
func topWord(words []string) (string, int) {
	counts := make(map[string]int, len(words))
	for _, w := range words {
		w = strings.ToLower(strings.TrimFunc(w, func(r rune) bool { return !isWordRune(r) }))
		if w != "" {
			counts[w]++
		}
	}

	best, bestCount := "", 0
	for w, c := range counts {
		if c > bestCount || (c == bestCount && w < best) {
			best, bestCount = w, c
		}
	}
	return best, bestCount
}
