package dalgo2rtdb

import (
	"bytes"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"

	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/record"
	"github.com/dal-go/record/update"
)

const maxSafeInteger = 1<<53 - 1

var null = json.RawMessage("null")

func missing(raw json.RawMessage) bool {
	return len(raw) == 0 || bytes.Equal(bytes.TrimSpace(raw), null)
}

func loadRecord(r record.Record, raw json.RawMessage) error {
	// Reset retrieval state first so a previously failed record is reusable.
	target := r.SetError(nil).Data()
	err := decodeData(target, raw)
	if err == nil && missing(raw) {
		err = record.ErrRecordNotFound
	}
	r.SetError(err)
	return err
}

func decodeData(target any, raw json.RawMessage) error {
	if target == nil {
		return nil
	}
	dst := reflect.ValueOf(target)
	switch dst.Kind() {
	case reflect.Pointer:
		if dst.IsNil() {
			break
		}
		fresh := reflect.New(dst.Elem().Type())
		if !missing(raw) {
			decoder := json.NewDecoder(bytes.NewReader(raw))
			decoder.UseNumber()
			if err := decoder.Decode(fresh.Interface()); err != nil {
				return fmt.Errorf("%w: decode record", ErrInvalidData)
			}
		}
		dst.Elem().Set(fresh.Elem())
		return nil
	case reflect.Map:
		if dst.IsNil() {
			break
		}
		fresh := reflect.New(dst.Type())
		if !missing(raw) {
			decoder := json.NewDecoder(bytes.NewReader(raw))
			decoder.UseNumber()
			if err := decoder.Decode(fresh.Interface()); err != nil {
				return fmt.Errorf("%w: decode record map", ErrInvalidData)
			}
		}
		dst.Clear()
		values := fresh.Elem().MapRange()
		for values.Next() {
			dst.SetMapIndex(values.Key(), values.Value())
		}
		return nil
	}
	return fmt.Errorf("%w: read target must be a non-nil pointer or map", ErrInvalidData)
}

func encodeRecord(r record.Record, path string) (json.RawMessage, error) {
	if err := r.Error(); err != nil {
		return nil, fmt.Errorf("%w: record has an error", ErrInvalidData)
	}
	persisted, err := encodeValue(r.Data(), path)
	if err == nil && missing(persisted) {
		err = fmt.Errorf("%w: a record must have a stored value", ErrInvalidData)
	}
	return persisted, err
}

func encodeValue(value any, path string) (json.RawMessage, error) {
	raw, err := jsonv2.Marshal(value, storedJSONOptions)
	if errors.Is(err, errUpdateValue) {
		return nil, fmt.Errorf("%w: field update command used as JSON data", dal.ErrNotSupported)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: encode JSON value", ErrInvalidData)
	}
	tree, err := readTree(raw)
	if err != nil {
		return nil, err
	}
	normalized, err := normalizeTree(tree, 1+strings.Count(path, "/"))
	if err != nil {
		return nil, err
	}
	return marshalTree(normalized)
}

var (
	errUpdateValue     = errors.New("field update command in JSON data")
	updateSentinelType = reflect.TypeOf(update.DeleteField)
	dalTransformType   = reflect.TypeOf(dal.Increment(0))
)

// Keep encoding/json's standard struct-tag and marshaler behavior. Reject
// names that would collapse before validation and DALgo's update commands,
// which otherwise encode as literal integers or empty objects.
var storedJSONOptions = jsonv2.JoinOptions(
	json.DefaultOptionsV1(),
	jsontext.AllowInvalidUTF8(false),
	jsontext.AllowDuplicateNames(false),
	jsonv2.WithMarshalers(jsonv2.MarshalToFunc(rejectUpdateValue)),
)

func rejectUpdateValue(_ *jsontext.Encoder, value any) error {
	typ := reflect.TypeOf(value)
	for typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	if typ == updateSentinelType || typ == dalTransformType {
		return errUpdateValue
	}
	return errors.ErrUnsupported // Use the ordinary JSON encoder for this type.
}

func readTree(raw json.RawMessage) (any, error) {
	if missing(raw) {
		return nil, nil
	}
	var value any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		return nil, fmt.Errorf("%w: decode JSON tree", ErrInvalidData)
	}
	return value, nil
}

func marshalTree(tree any) (json.RawMessage, error) {
	out, err := json.Marshal(restoreArrays(tree))
	if err != nil {
		return nil, fmt.Errorf("%w: encode JSON tree", ErrInvalidData)
	}
	return out, nil
}

// RTDB returns dense, canonical numeric child keys as a JSON array with null
// placeholders for gaps. Stage the same shape that a subsequent GET returns.
func restoreArrays(tree any) any {
	children, ok := tree.(map[string]any)
	if !ok || len(children) == 0 {
		return tree
	}
	last := -1
	array := true
	for name, child := range children {
		children[name] = restoreArrays(child)
		if array {
			index, err := strconv.Atoi(name)
			array = err == nil && index >= 0 && index < 2*len(children) && strconv.Itoa(index) == name
			last = max(last, index)
		}
	}
	if !array {
		return children
	}
	items := make([]any, last+1)
	for name, child := range children {
		index, _ := strconv.Atoi(name)
		items[index] = child
	}
	return items
}

func normalizeTree(value any, depth int) (any, error) {
	if depth > maxDepth {
		return nil, fmt.Errorf("%w: RTDB tree exceeds maximum depth", ErrInvalidData)
	}
	switch node := value.(type) {
	case []any:
		// In RTDB an array is a tree with integer child keys. Convert before
		// editing so a field patch addresses those same keys.
		if len(node) == 0 {
			return nil, nil
		}
		object := make(map[string]any, len(node))
		for i, child := range node {
			object[strconv.Itoa(i)] = child
		}
		return normalizeTree(object, depth)
	case map[string]any:
		for key, child := range node {
			if !validSegment(key) {
				return nil, fmt.Errorf("%w: unsafe JSON child name", ErrInvalidData)
			}
			normalized, err := normalizeTree(child, depth+1)
			if err != nil {
				return nil, err
			}
			if normalized == nil {
				delete(node, key)
			} else {
				node[key] = normalized
			}
		}
		if len(node) == 0 {
			return nil, nil
		}
	case json.Number:
		n, err := node.Float64()
		if err != nil || n < -maxSafeInteger || n > maxSafeInteger {
			return nil, fmt.Errorf("%w: unsafe JSON number", ErrInvalidData)
		}
	}
	return value, nil
}

func fieldUpdates(path string, changes []update.Update) (map[string]json.RawMessage, error) {
	result := make(map[string]json.RawMessage, len(changes))
	for _, change := range changes {
		if change == nil {
			return nil, fmt.Errorf("%w: nil field update", ErrInvalidData)
		}
		field := []string(change.FieldPath())
		if name := change.FieldName(); name != "" {
			if len(field) != 0 {
				return nil, ErrInvalidKey
			}
			field = []string{name}
		}
		if len(field) == 0 || strings.Count(path, "/")+len(field) >= maxDepth {
			return nil, ErrInvalidKey
		}
		for _, segment := range field {
			if !validSegment(segment) {
				return nil, ErrInvalidKey
			}
		}
		name := strings.Join(field, "/")
		var raw json.RawMessage
		var err error
		switch value := change.Value(); value {
		case update.DeleteField:
			raw = null
		default:
			raw, err = encodeValue(value, path+"/"+name)
		}
		if err != nil {
			return nil, err
		}
		if err := addPath(result, name, raw); err != nil {
			return nil, err
		}
	}
	return result, validateDisjoint(result)
}

func applyUpdates(raw json.RawMessage, recordPath string, updates map[string]json.RawMessage) (json.RawMessage, error) {
	base, err := readTree(raw)
	if err != nil {
		return nil, err
	}
	depth := 1 + strings.Count(recordPath, "/")
	root, err := normalizeTree(base, depth)
	if err != nil {
		return nil, err
	}
	for path, patch := range updates {
		value, err := readTree(patch)
		if err != nil {
			return nil, err
		}
		root = applyField(root, strings.Split(path, "/"), value)
	}
	// applyField can leave empty ancestors after the final child is deleted.
	normalized, err := normalizeTree(root, depth)
	if err != nil {
		return nil, err
	}
	return marshalTree(normalized)
}

func applyField(node any, path []string, value any) any {
	if len(path) == 0 {
		return value
	}
	object, ok := node.(map[string]any)
	if !ok {
		if value == nil {
			// Deleting a nonexistent child leaves a scalar or absent parent alone.
			return node
		}
		object = make(map[string]any)
	}
	child := applyField(object[path[0]], path[1:], value)
	if child == nil {
		delete(object, path[0])
	} else {
		object[path[0]] = child
	}
	return object
}
