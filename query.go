package dalgo2rtdb

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"

	firedb "firebase.google.com/go/v4/db"
	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/dalgo/recordset"
	"github.com/dal-go/record"
)

const maxQueryLimit = 1000

type queryPlan struct {
	collection    string
	field         string
	limit         int
	lower         any
	upper         any
	cursor        string
	exclusive     bool
	stringSort    bool
	greatestValue bool
}

type queryRow struct {
	key   string
	value json.RawMessage
	num   float64
	text  []uint16
}

func (d *database) ExecuteQueryToRecordsReader(ctx context.Context, query dal.Query) (dal.RecordsReader, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q, ok := query.(dal.StructuredQuery)
	if !ok {
		return nil, unsupportedQuery()
	}
	plan, err := d.planQuery(q)
	if err != nil {
		return nil, err
	}
	// DALgo's generic query planner can attempt to scan a bounded source
	// with no row factory. Reject that shape before any fallback I/O.
	firstRecord := q.IntoRecord()
	if firstRecord == nil {
		return nil, unsupportedQuery()
	}
	rows, err := d.queryRows(ctx, plan)
	if err != nil {
		return nil, err
	}
	records := make([]record.Record, 0, len(rows))
	for i, row := range rows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		r := firstRecord
		if i != 0 {
			r = q.IntoRecord()
		}
		if r == nil || r.Key() == nil || !validSegment(row.key) {
			return nil, fmt.Errorf("%w: query requires a record factory with a valid key", ErrInvalidKey)
		}
		r.Key().ID = row.key
		path, err := recordPath(r)
		if err != nil || path != plan.collection+"/"+row.key {
			return nil, fmt.Errorf("%w: query record factory uses a different collection", ErrInvalidKey)
		}
		if err := loadRecord(r, row.value); err != nil {
			return nil, err
		}
		records = append(records, r)
	}
	return &queryReader{records: records, keyOrder: plan.field == "" && !plan.greatestValue}, nil
}

func (d *database) ExecuteQueryToRecordsetReader(context.Context, dal.Query, ...recordset.Option) (dal.RecordsetReader, error) {
	return nil, unsupportedQuery()
}

func unsupportedQuery() error {
	return fmt.Errorf("%w: expected a bounded RTDB collection query", dal.ErrNotSupported)
}

func (d *database) planQuery(q dal.StructuredQuery) (queryPlan, error) {
	var plan queryPlan
	from := q.From()
	order := q.OrderBy()
	limit := q.Limit()
	if from == nil || len(from.Joins()) != 0 || q.Offset() != 0 || limit < 1 || limit > maxQueryLimit ||
		len(q.Columns()) != 0 || len(q.GroupBy()) != 0 || q.Having() != nil ||
		len(order) != 1 || order[0] == nil {
		return plan, unsupportedQuery()
	}
	collection, ok := from.Base().(dal.CollectionRef)
	if !ok || collection.Database() != "" || collection.Schema() != "" || collection.ScanLimit() != 0 ||
		len(collection.ScanOrders()) != 0 {
		return plan, unsupportedQuery()
	}
	path, err := collectionPath(collection.Name(), collection.Parent())
	if err != nil {
		return plan, err
	}
	field, ok := order[0].Expression().(dal.FieldRef)
	if !ok || field.Source() != "" {
		return plan, unsupportedQuery()
	}
	plan.collection, plan.limit = path, limit
	if order[0].Descending() {
		root, _, _ := strings.Cut(path, "/")
		if _, indexed := d.valueIndexRoots[root]; !indexed || field.Name() != "$value" || limit != 1 ||
			q.Where() != nil || q.StartFrom() != "" || q.StartAfter() != "" {
			return queryPlan{}, unsupportedQuery()
		}
		plan.greatestValue = true
		return plan, nil
	}
	if field.IsID() {
		if q.Where() != nil || (q.StartFrom() != "" && q.StartAfter() != "") {
			return plan, unsupportedQuery()
		}
		plan.cursor = string(q.StartFrom())
		if q.StartAfter() != "" {
			plan.cursor, plan.exclusive = string(q.StartAfter()), true
		}
		if plan.cursor != "" && !validSegment(plan.cursor) {
			return plan, ErrInvalidKey
		}
		return plan, nil
	}
	if q.StartFrom() != "" || q.StartAfter() != "" || !d.indexes[path][field.Name()] {
		return plan, unsupportedQuery()
	}
	plan.field = field.Name()
	if err := plan.indexBounds(q.Where()); err != nil {
		return plan, err
	}
	return plan, nil
}

func (p *queryPlan) indexBounds(where dal.Condition) error {
	switch filter := where.(type) {
	case dal.Comparison:
		value, ok := p.comparisonValue(filter)
		number, numeric := safeInteger(value)
		if !ok || !numeric || filter.Operator != dal.LessOrEqual {
			return unsupportedQuery()
		}
		p.lower, p.upper = -maxSafeInteger, number
		return nil
	case dal.GroupCondition:
		if filter.Operator() != dal.And || len(filter.Conditions()) != 2 {
			return unsupportedQuery()
		}
		return p.stringBounds(filter.Conditions())
	default:
		return unsupportedQuery()
	}
}

func (p *queryPlan) comparisonValue(comparison dal.Comparison) (any, bool) {
	field, isField := comparison.Left.(dal.FieldRef)
	constant, isLiteral := comparison.Right.(dal.Constant)
	return constant.Value, isField && isLiteral && !field.IsID() && field.Source() == "" && field.Name() == p.field
}

func safeInteger(value any) (int64, bool) {
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		number := v.Int()
		return number, number >= -maxSafeInteger && number <= maxSafeInteger
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		number := v.Uint()
		return int64(number), number <= maxSafeInteger
	default:
		return 0, false
	}
}

func (p *queryPlan) stringBounds(conditions []dal.Condition) error {
	for _, condition := range conditions {
		item, ok := condition.(dal.Comparison)
		if !ok {
			return unsupportedQuery()
		}
		literal, sameField := p.comparisonValue(item)
		value, stringValue := literal.(string)
		if !sameField || !stringValue || !utf8.ValidString(value) {
			return unsupportedQuery()
		}
		switch item.Operator {
		case dal.GreaterThen, dal.GreaterOrEqual:
			if p.lower != nil {
				return unsupportedQuery()
			}
			if item.Operator == dal.GreaterThen {
				value += "\x00"
			}
			p.lower = value
		case dal.LessOrEqual:
			if p.upper != nil {
				return unsupportedQuery()
			}
			p.upper = value
		default:
			return unsupportedQuery()
		}
	}
	if p.lower == nil || p.upper == nil {
		return unsupportedQuery()
	}
	p.stringSort = true
	return nil
}

func (d *database) queryRows(ctx context.Context, plan queryPlan) ([]queryRow, error) {
	if plan.greatestValue {
		return d.greatestValueRows(ctx, plan.collection)
	}
	ref := d.client.NewRef(plan.collection)
	wireLimit := plan.limit
	var query *firedb.Query
	if plan.field != "" {
		query = ref.OrderByChild(plan.field).StartAt(plan.lower).EndAt(plan.upper)
	} else {
		query = ref.OrderByKey()
		if plan.cursor != "" {
			query = query.StartAt(plan.cursor)
		}
		if plan.exclusive {
			wireLimit++
		}
	}
	var raw json.RawMessage
	if err := d.getQueryResponse(ctx, plan.collection, query.LimitToFirst(wireLimit), &raw); err != nil {
		return nil, err
	}
	nodes, err := queryNodes(raw)
	if err != nil {
		return nil, err
	}
	if len(nodes) > wireLimit {
		return nil, fmt.Errorf("%w: query response exceeded server limit", ErrBackend)
	}
	rows := make([]queryRow, 0, len(nodes))
	for key, value := range nodes {
		if plan.exclusive && plan.cursor == key {
			continue
		}
		row := queryRow{key: key, value: value}
		if plan.field != "" {
			if err := row.loadIndex(plan); err != nil {
				return nil, err
			}
		}
		rows = append(rows, row)
	}
	slices.SortFunc(rows, func(a, b queryRow) int {
		order := cmp.Compare(a.num, b.num)
		if plan.stringSort {
			order = slices.Compare(a.text, b.text)
		}
		if order != 0 {
			return order
		}
		return compareKeys(a.key, b.key)
	})
	return rows[:min(plan.limit, len(rows))], nil
}

func queryNodes(raw json.RawMessage) (map[string]json.RawMessage, error) {
	if missing(raw) {
		return nil, nil
	}
	nodes := make(map[string]json.RawMessage)
	if raw[0] == '[' {
		var indexed []json.RawMessage
		if err := json.Unmarshal(raw, &indexed); err != nil {
			return nil, fmt.Errorf("%w: invalid RTDB list", ErrInvalidData)
		}
		for i, value := range indexed {
			if !missing(value) {
				nodes[strconv.Itoa(i)] = value
			}
		}
	} else if err := json.Unmarshal(raw, &nodes); err != nil {
		return nil, fmt.Errorf("%w: invalid RTDB collection", ErrInvalidData)
	}
	return nodes, nil
}

func (r *queryRow) loadIndex(plan queryPlan) error {
	raw := r.value
	for segment := range strings.SplitSeq(plan.field, "/") {
		fields, err := queryNodes(raw)
		if err != nil {
			return err
		}
		raw = fields[segment]
	}
	if plan.stringSort {
		var value string
		if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &value) != nil {
			return fmt.Errorf("%w: invalid string index value", ErrInvalidData)
		}
		r.text = utf16.Encode([]rune(value))
		return nil
	}
	number, err := strconv.ParseFloat(string(raw), 64)
	if err != nil {
		return fmt.Errorf("%w: invalid numeric index value", ErrInvalidData)
	}
	r.num = number
	return nil
}

func compareKeys(a, b string) int {
	ai, aNumeric := integerKey(a)
	bi, bNumeric := integerKey(b)
	switch {
	case aNumeric && bNumeric:
		if order := cmp.Compare(ai, bi); order != 0 {
			return order
		}
		if order := cmp.Compare(len(a), len(b)); order != 0 {
			return order
		}
	case aNumeric:
		return -1
	case bNumeric:
		return 1
	}
	return slices.Compare(utf16.Encode([]rune(a)), utf16.Encode([]rune(b)))
}

func integerKey(key string) (int64, bool) {
	if len(key) > 11 || strings.HasPrefix(key, "+") {
		return 0, false
	}
	value, err := strconv.ParseInt(key, 10, 32)
	return value, err == nil
}

type queryReader struct {
	records  []record.Record
	current  string
	position int
	keyOrder bool
	closed   bool
}

func (r *queryReader) Next() (record.Record, error) {
	if r.closed {
		return nil, dal.ErrReaderClosed
	}
	if r.position >= len(r.records) {
		return nil, dal.ErrNoMoreRecords
	}
	record := r.records[r.position]
	r.position++
	r.current = record.Key().ID.(string)
	return record, nil
}

func (r *queryReader) Cursor() (string, error) {
	switch {
	case r.closed:
		return "", dal.ErrReaderClosed
	case !r.keyOrder:
		return "", dal.ErrNotSupported
	case r.position == 0:
		return "", dal.ErrReaderNotStarted
	default:
		return r.current, nil
	}
}

func (r *queryReader) Close() error {
	r.records = nil
	r.closed = true
	return nil
}
