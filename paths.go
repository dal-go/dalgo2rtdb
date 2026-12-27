package dalgo2rtdb

import (
	"fmt"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/dal-go/record"
)

func validSegment(segment string) bool {
	if segment == "" || len(segment) > 768 || !utf8.ValidString(segment) ||
		strings.TrimSpace(segment) == "" || strings.ContainsAny(segment, "./#$[]%?\\") {
		return false
	}
	for _, r := range segment {
		if r < 32 || r == 127 {
			return false
		}
	}
	return true
}

func validatePath(path string) error {
	segments := strings.Split(path, "/")
	if len(segments) > maxDepth {
		return ErrInvalidKey
	}
	for _, segment := range segments {
		if !validSegment(segment) {
			return ErrInvalidKey
		}
	}
	return nil
}

func keyPath(key *record.Key) (string, error) {
	if key == nil {
		return "", ErrInvalidKey
	}
	parts := make([]string, 0, 4)
	for k := key; k != nil; k = k.Parent() {
		id, ok := k.ID.(string)
		if !ok || !validSegment(id) || len(parts) == maxDepth {
			return "", ErrInvalidKey
		}
		parts = append(parts, k.Collection()+"/"+id)
	}
	for i, j := 0, len(parts)-1; i < j; i, j = i+1, j-1 {
		parts[i], parts[j] = parts[j], parts[i]
	}
	path := strings.Join(parts, "/")
	return path, validatePath(path)
}

func recordPath(r record.Record) (string, error) {
	if r == nil {
		return "", ErrInvalidKey
	}
	return keyPath(r.Key())
}

func collectionPath(name string, parent *record.Key) (string, error) {
	if parent != nil {
		path, err := keyPath(parent)
		if err != nil {
			return "", err
		}
		name = path + "/" + name
	}
	if strings.Count(name, "/") >= maxDepth-1 {
		return "", ErrInvalidKey
	}
	return name, validatePath(name)
}

func addPath[T any](items map[string]T, path string, value T) error {
	if _, exists := items[path]; exists {
		return fmt.Errorf("%w: duplicate batch path", ErrInvalidKey)
	}
	items[path] = value
	return nil
}

func validateDisjoint[T any](items map[string]T) error {
	paths := make([]string, 0, len(items))
	for path := range items {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	for _, path := range paths {
		children := path + "/"
		i := sort.SearchStrings(paths, children)
		if i < len(paths) && strings.HasPrefix(paths[i], children) {
			return fmt.Errorf("%w: overlapping batch paths", ErrInvalidKey)
		}
	}
	return nil
}
