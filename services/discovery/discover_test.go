package discovery

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"inventory/infra/cloud"
	"inventory/infra/store"
	"inventory/model"
)

// --- Minimal %#v inspector for store.Cond and store.Op (no reflect/unsafe) ---

type parsedVal struct {
	kind uint8
	s    string
	i    int64
	b    bool
}

type parsedCond struct {
	field string
	op    string
	v     parsedVal
	vs    []parsedVal
}

type parsedOp struct {
	kind    string
	account string
	id      string
	doc     map[string]parsedVal
	set     map[string]parsedVal
	conds   []parsedCond
}

type reprParser struct {
	src string
	pos int
}

func (p *reprParser) skipSpace() {
	for p.pos < len(p.src) {
		switch p.src[p.pos] {
		case ' ', '\t', '\n', '\r':
			p.pos++
		default:
			return
		}
	}
}

func (p *reprParser) expect(lit string) {
	p.skipSpace()
	if !strings.HasPrefix(p.src[p.pos:], lit) {
		panic(fmt.Sprintf("reprParser: expected %q at %d in %s", lit, p.pos, p.src[p.pos:]))
	}
	p.pos += len(lit)
}

func (p *reprParser) consume(lit string) bool {
	p.skipSpace()
	if strings.HasPrefix(p.src[p.pos:], lit) {
		p.pos += len(lit)
		return true
	}
	return false
}

func (p *reprParser) parseQuoted() string {
	p.skipSpace()
	if p.pos >= len(p.src) || p.src[p.pos] != '"' {
		panic(fmt.Sprintf("reprParser: expected '\"' at %d in %s", p.pos, p.src[p.pos:]))
	}
	start := p.pos
	p.pos++
	for p.pos < len(p.src) {
		ch := p.src[p.pos]
		p.pos++
		if ch == '\\' && p.pos < len(p.src) {
			p.pos++
			continue
		}
		if ch == '"' {
			s, err := strconv.Unquote(p.src[start:p.pos])
			if err != nil {
				panic(err)
			}
			return s
		}
	}
	panic("reprParser: unterminated string")
}

func (p *reprParser) parseToken() string {
	p.skipSpace()
	start := p.pos
	for p.pos < len(p.src) {
		switch p.src[p.pos] {
		case ',', '}', ' ', '\t', '\n', '\r':
			return p.src[start:p.pos]
		default:
			p.pos++
		}
	}
	return p.src[start:p.pos]
}

func (p *reprParser) parseUint8() uint8 {
	tok := p.parseToken()
	v, err := strconv.ParseUint(tok, 0, 8)
	if err != nil {
		panic(fmt.Sprintf("reprParser: bad uint8 %q: %v", tok, err))
	}
	return uint8(v)
}

func (p *reprParser) parseInt64() int64 {
	tok := p.parseToken()
	v, err := strconv.ParseInt(tok, 10, 64)
	if err != nil {
		panic(fmt.Sprintf("reprParser: bad int64 %q: %v", tok, err))
	}
	return v
}

func (p *reprParser) parseBool() bool {
	tok := p.parseToken()
	switch tok {
	case "true":
		return true
	case "false":
		return false
	default:
		panic(fmt.Sprintf("reprParser: bad bool %q", tok))
	}
}

func (p *reprParser) parseValue() parsedVal {
	p.expect("wire.Value{")
	var v parsedVal
	p.expect("K:")
	v.kind = p.parseUint8()
	p.expect(",")
	p.expect("S:")
	v.s = p.parseQuoted()
	p.expect(",")
	p.expect("I:")
	v.i = p.parseInt64()
	p.expect(",")
	p.expect("B:")
	v.b = p.parseBool()
	p.expect("}")
	return v
}

func (p *reprParser) parseValueSlice() []parsedVal {
	if p.consume("[]wire.Value(nil)") {
		return nil
	}
	p.expect("[]wire.Value{")
	var out []parsedVal
	for !p.consume("}") {
		if len(out) > 0 {
			p.expect(",")
		}
		out = append(out, p.parseValue())
	}
	return out
}

func (p *reprParser) parseStringSlice() []string {
	if p.consume("[]string(nil)") {
		return nil
	}
	p.expect("[]string{")
	var out []string
	for !p.consume("}") {
		if len(out) > 0 {
			p.expect(",")
		}
		out = append(out, p.parseQuoted())
	}
	return out
}

func (p *reprParser) parseDoc() map[string]parsedVal {
	if p.consume("wire.Doc(nil)") {
		return nil
	}
	p.expect("wire.Doc{")
	out := map[string]parsedVal{}
	for !p.consume("}") {
		if len(out) > 0 {
			p.expect(",")
		}
		k := p.parseQuoted()
		p.expect(":")
		out[k] = p.parseValue()
	}
	return out
}

func (p *reprParser) parseCondBody() parsedCond {
	p.expect("wire.Cond{")
	var c parsedCond
	p.expect("Field:")
	c.field = p.parseQuoted()
	p.expect(",")
	p.expect("Op:")
	c.op = p.parseQuoted()
	p.expect(",")
	p.expect("V:")
	c.v = p.parseValue()
	p.expect(",")
	p.expect("Vs:")
	c.vs = p.parseValueSlice()
	p.expect("}")
	return c
}

func (p *reprParser) parseCondSlice() []parsedCond {
	if p.consume("[]wire.Cond(nil)") {
		return nil
	}
	p.expect("[]wire.Cond{")
	var out []parsedCond
	for !p.consume("}") {
		if len(out) > 0 {
			p.expect(",")
		}
		out = append(out, p.parseCondBody())
	}
	return out
}

func parseCond(c store.Cond) parsedCond {
	p := &reprParser{src: fmt.Sprintf("%#v", c)}
	p.expect("store.Cond{c:")
	out := p.parseCondBody()
	p.expect("}")
	return out
}

func parseOp(op store.Op) parsedOp {
	p := &reprParser{src: fmt.Sprintf("%#v", op)}
	p.expect("store.Op{op:wire.BulkOp{")
	var out parsedOp
	p.expect("Kind:")
	out.kind = p.parseQuoted()
	p.expect(",")
	p.expect("Account:")
	out.account = p.parseQuoted()
	p.expect(",")
	p.expect("ID:")
	out.id = p.parseQuoted()
	p.expect(",")
	p.expect("Doc:")
	out.doc = p.parseDoc()
	p.expect(",")
	p.expect("Set:")
	out.set = p.parseDoc()
	p.expect(",")
	p.expect("SetOnInsert:")
	_ = p.parseDoc()
	p.expect(",")
	p.expect("Unset:")
	_ = p.parseStringSlice()
	p.expect(",")
	p.expect("If:")
	out.conds = p.parseCondSlice()
	p.expect(",")
	p.expect("Upsert:")
	_ = p.parseBool()
	p.expect("}}")
	return out
}

func parseFields(f store.Fields) map[string]any {
	out := make(map[string]any, len(f))
	for _, k := range slices.Sorted(maps.Keys(f)) {
		out[k] = f[k]
	}
	return out
}

func parseConds(cs []store.Cond) []parsedCond {
	out := make([]parsedCond, len(cs))
	for i, c := range cs {
		out[i] = parseCond(c)
	}
	return out
}

// --- In-memory fake store & cloud ---

const (
	wireKNull   uint8 = 0
	wireKString uint8 = 1
	wireKInt    uint8 = 2
	wireKBool   uint8 = 3
	wireKTime   uint8 = 4
)

func volKey(account, id string) string { return account + "\x00" + id }

func getVolField(v model.Volume, field string) (parsedVal, bool) {
	switch field {
	case "account":
		return parsedVal{kind: wireKString, s: v.Account}, true
	case "id":
		return parsedVal{kind: wireKString, s: v.ID}, true
	case "region":
		return parsedVal{kind: wireKString, s: v.Region}, true
	case "size_gib":
		return parsedVal{kind: wireKInt, i: int64(v.SizeGiB)}, true
	case "type":
		return parsedVal{kind: wireKString, s: v.Type}, true
	case "iops":
		return parsedVal{kind: wireKInt, i: int64(v.IOPS)}, true
	case "throughput":
		return parsedVal{kind: wireKInt, i: int64(v.Throughput)}, true
	case "attached_to":
		return parsedVal{kind: wireKString, s: v.AttachedTo}, true
	case "instance_type":
		return parsedVal{kind: wireKString, s: v.InstanceType}, true
	case "source_id":
		return parsedVal{kind: wireKString, s: v.SourceID}, true
	case "array_id":
		return parsedVal{kind: wireKString, s: v.ArrayID}, true
	case "members":
		return parsedVal{kind: wireKInt, i: int64(v.Members)}, true
	case "status":
		return parsedVal{kind: wireKString, s: string(v.Status)}, true
	case "created_at":
		if v.CreatedAt.IsZero() {
			return parsedVal{}, false
		}
		return parsedVal{kind: wireKTime, i: v.CreatedAt.UnixNano()}, true
	case "updated_at":
		if v.UpdatedAt.IsZero() {
			return parsedVal{}, false
		}
		return parsedVal{kind: wireKTime, i: v.UpdatedAt.UnixNano()}, true
	case "rev":
		if v.Rev == 0 {
			return parsedVal{}, false
		}
		return parsedVal{kind: wireKInt, i: v.Rev}, true
	default:
		panic("unexpected field: " + field)
	}
}

func valsEqual(a, b parsedVal) bool {
	if a.kind != b.kind {
		return false
	}
	switch a.kind {
	case wireKString:
		return a.s == b.s
	case wireKInt, wireKTime:
		return a.i == b.i
	case wireKBool:
		return a.b == b.b
	default:
		return true
	}
}

func matchCond(v model.Volume, c parsedCond, storeNow time.Time) bool {
	got, exists := getVolField(v, c.field)
	switch c.op {
	case "exists":
		return exists
	case "notexists":
		return !exists
	case "eq":
		return exists && valsEqual(got, c.v)
	case "ne":
		return !exists || !valsEqual(got, c.v)
	case "in":
		if !exists {
			return false
		}
		for _, want := range c.vs {
			if valsEqual(got, want) {
				return true
			}
		}
		return false
	case "nin":
		if !exists {
			return true
		}
		for _, bad := range c.vs {
			if valsEqual(got, bad) {
				return false
			}
		}
		return true
	case "gte":
		return exists && got.kind == c.v.kind && got.i >= c.v.i
	case "olderthan":
		if !exists || got.kind != wireKTime {
			return false
		}
		cutoff := storeNow.Add(-time.Duration(c.v.i)).UnixNano()
		return got.i < cutoff
	default:
		panic("unsupported cond op: " + c.op)
	}
}

func matchAllConds(v model.Volume, conds []parsedCond, storeNow time.Time) bool {
	for _, c := range conds {
		if !matchCond(v, c, storeNow) {
			return false
		}
	}
	return true
}

func applyDocMap(v model.Volume, m map[string]parsedVal) (model.Volume, bool) {
	modified := false
	for _, k := range slices.Sorted(maps.Keys(m)) {
		val := m[k]
		switch k {
		case "account":
			if v.Account != val.s {
				v.Account = val.s
				modified = true
			}
		case "id":
			if v.ID != val.s {
				v.ID = val.s
				modified = true
			}
		case "region":
			if v.Region != val.s {
				v.Region = val.s
				modified = true
			}
		case "size_gib":
			if v.SizeGiB != int(val.i) {
				v.SizeGiB = int(val.i)
				modified = true
			}
		case "type":
			if v.Type != val.s {
				v.Type = val.s
				modified = true
			}
		case "iops":
			if v.IOPS != int(val.i) {
				v.IOPS = int(val.i)
				modified = true
			}
		case "throughput":
			if v.Throughput != int(val.i) {
				v.Throughput = int(val.i)
				modified = true
			}
		case "attached_to":
			if v.AttachedTo != val.s {
				v.AttachedTo = val.s
				modified = true
			}
		case "instance_type":
			if v.InstanceType != val.s {
				v.InstanceType = val.s
				modified = true
			}
		case "source_id":
			if v.SourceID != val.s {
				v.SourceID = val.s
				modified = true
			}
		case "array_id":
			if v.ArrayID != val.s {
				v.ArrayID = val.s
				modified = true
			}
		case "members":
			if v.Members != int(val.i) {
				v.Members = int(val.i)
				modified = true
			}
		case "status":
			if v.Status != model.Status(val.s) {
				v.Status = model.Status(val.s)
				modified = true
			}
		}
	}
	return v, modified
}

func projectVolume(v model.Volume, fields []string) model.Volume {
	if len(fields) == 0 {
		return v
	}
	var out model.Volume
	for _, f := range fields {
		switch f {
		case "account":
			out.Account = v.Account
		case "id":
			out.ID = v.ID
		case "region":
			out.Region = v.Region
		case "size_gib":
			out.SizeGiB = v.SizeGiB
		case "type":
			out.Type = v.Type
		case "iops":
			out.IOPS = v.IOPS
		case "throughput":
			out.Throughput = v.Throughput
		case "attached_to":
			out.AttachedTo = v.AttachedTo
		case "instance_type":
			out.InstanceType = v.InstanceType
		case "source_id":
			out.SourceID = v.SourceID
		case "array_id":
			out.ArrayID = v.ArrayID
		case "members":
			out.Members = v.Members
		case "status":
			out.Status = v.Status
		case "updated_at":
			out.UpdatedAt = v.UpdatedAt
		case "created_at":
			out.CreatedAt = v.CreatedAt
		case "rev":
			out.Rev = v.Rev
		}
	}
	return out
}

type recordedFind struct {
	where  []parsedCond
	fields []string
	limit  int
	after  string
}

type recordedUpdate struct {
	account string
	id      string
	set     map[string]any
	conds   []parsedCond
}

type fakeVolumeStore struct {
	now          time.Time
	docs         map[string]model.Volume
	findPageSize int

	findCalls      []recordedFind
	getCalls       []string
	updateCalls    []recordedUpdate
	bulkBatchSizes []int
	bulkOps        []parsedOp

	bulkErrQueue []error
	itemErrQueue map[string][]error
	beforeBulk   func(ops []parsedOp)
}

func newFakeVolumeStore(now time.Time) *fakeVolumeStore {
	return &fakeVolumeStore{
		now:  now,
		docs: map[string]model.Volume{},
	}
}

func (s *fakeVolumeStore) seed(v model.Volume) {
	if v.CreatedAt.IsZero() {
		v.CreatedAt = s.now.Add(-10 * time.Minute)
	}
	if v.UpdatedAt.IsZero() {
		v.UpdatedAt = v.CreatedAt
	}
	if v.Rev == 0 {
		v.Rev = 1
	}
	s.docs[volKey(v.Account, v.ID)] = v
}

func (s *fakeVolumeStore) Get(_ context.Context, account, id string, fields ...string) (model.Volume, bool, error) {
	s.getCalls = append(s.getCalls, account+":"+id)
	v, ok := s.docs[volKey(account, id)]
	if !ok {
		return model.Volume{}, false, nil
	}
	return projectVolume(v, fields), true, nil
}

func (s *fakeVolumeStore) Find(_ context.Context, q store.Query) ([]model.Volume, string, error) {
	where := parseConds(q.Where)
	s.findCalls = append(s.findCalls, recordedFind{
		where:  where,
		fields: slices.Clone(q.Fields),
		limit:  q.Limit,
		after:  q.After,
	})

	limit := q.Limit
	if limit <= 0 {
		limit = 100
	}
	if s.findPageSize > 0 && s.findPageSize < limit {
		limit = s.findPageSize
	}

	keys := slices.Sorted(maps.Keys(s.docs))
	var out []model.Volume
	var lastKey string
	var next string
	for _, k := range keys {
		if q.After != "" && k <= q.After {
			continue
		}
		doc := s.docs[k]
		if !matchAllConds(doc, where, s.now) {
			continue
		}
		if len(out) == limit {
			next = lastKey
			break
		}
		out = append(out, projectVolume(doc, q.Fields))
		lastKey = k
	}
	return out, next, nil
}

func (s *fakeVolumeStore) Put(_ context.Context, doc model.Volume, cond ...store.Cond) (model.Volume, error) {
	k := volKey(doc.Account, doc.ID)
	cur, exists := s.docs[k]
	if !matchAllConds(cur, parseConds(cond), s.now) {
		return model.Volume{}, store.ErrConditionFailed
	}
	if exists {
		doc.CreatedAt = cur.CreatedAt
		doc.Rev = cur.Rev + 1
	} else {
		doc.CreatedAt = s.now
		doc.Rev = 1
	}
	doc.UpdatedAt = s.now
	s.docs[k] = doc
	return doc, nil
}

func (s *fakeVolumeStore) Update(_ context.Context, account, id string, u store.Update) (store.Result, error) {
	conds := parseConds(u.If)
	s.updateCalls = append(s.updateCalls, recordedUpdate{
		account: account,
		id:      id,
		set:     parseFields(u.Set),
		conds:   conds,
	})
	k := volKey(account, id)
	cur, exists := s.docs[k]
	if !exists || !matchAllConds(cur, conds, s.now) {
		return store.Result{Matched: false}, nil
	}
	updated, modified := applyStoreFields(cur, u.Set)
	if modified {
		updated.UpdatedAt = s.now
		updated.Rev = cur.Rev + 1
		s.docs[k] = updated
	}
	return store.Result{Matched: true, Modified: modified}, nil
}

func applyStoreFields(v model.Volume, f store.Fields) (model.Volume, bool) {
	modified := false
	for _, k := range slices.Sorted(maps.Keys(f)) {
		val := f[k]
		switch k {
		case "size_gib":
			n := val.(int)
			if v.SizeGiB != n {
				v.SizeGiB = n
				modified = true
			}
		case "status":
			st := val.(model.Status)
			if v.Status != st {
				v.Status = st
				modified = true
			}
		}
	}
	return v, modified
}

func (s *fakeVolumeStore) Bulk(_ context.Context, ops []store.Op) ([]store.Result, error) {
	parsed := make([]parsedOp, len(ops))
	for i, op := range ops {
		parsed[i] = parseOp(op)
	}
	s.bulkBatchSizes = append(s.bulkBatchSizes, len(ops))
	s.bulkOps = append(s.bulkOps, parsed...)

	if s.beforeBulk != nil {
		s.beforeBulk(parsed)
	}
	if len(s.bulkErrQueue) > 0 {
		err := s.bulkErrQueue[0]
		s.bulkErrQueue = s.bulkErrQueue[1:]
		if err != nil {
			return nil, err
		}
	}

	results := make([]store.Result, len(parsed))
	for i, op := range parsed {
		targetID := op.id
		if targetID == "" && op.doc != nil {
			targetID = op.doc["id"].s
		}
		if s.itemErrQueue != nil && len(s.itemErrQueue[targetID]) > 0 {
			err := s.itemErrQueue[targetID][0]
			s.itemErrQueue[targetID] = s.itemErrQueue[targetID][1:]
			if err != nil {
				results[i] = store.Result{Err: err}
				continue
			}
		}

		switch op.kind {
		case "put":
			acct := op.doc["account"].s
			id := op.doc["id"].s
			k := volKey(acct, id)
			cur, exists := s.docs[k]
			if !matchAllConds(cur, op.conds, s.now) {
				results[i] = store.Result{Err: store.ErrConditionFailed}
				continue
			}
			var doc model.Volume
			doc, _ = applyDocMap(doc, op.doc)
			if exists {
				doc.CreatedAt = cur.CreatedAt
				doc.Rev = cur.Rev + 1
			} else {
				doc.CreatedAt = s.now
				doc.Rev = 1
			}
			doc.UpdatedAt = s.now
			s.docs[k] = doc
			results[i] = store.Result{Matched: true, Modified: true, Inserted: !exists}
		case "update":
			k := volKey(op.account, op.id)
			cur, exists := s.docs[k]
			if !exists || !matchAllConds(cur, op.conds, s.now) {
				results[i] = store.Result{Matched: false}
				continue
			}
			updated, modified := applyDocMap(cur, op.set)
			if modified {
				updated.UpdatedAt = s.now
				updated.Rev = cur.Rev + 1
				s.docs[k] = updated
			}
			results[i] = store.Result{Matched: true, Modified: modified}
		default:
			panic("unexpected bulk op kind: " + op.kind)
		}
	}
	return results, nil
}

type fakeConnectionStore struct {
	docs         map[string]model.Connection
	findPageSize int
	findCalls    int
	getCalls     int
}

func (c *fakeConnectionStore) Get(_ context.Context, _, _ string, _ ...string) (model.Connection, bool, error) {
	c.getCalls++
	return model.Connection{}, false, nil
}

func (c *fakeConnectionStore) Find(_ context.Context, q store.Query) ([]model.Connection, string, error) {
	c.findCalls++
	limit := q.Limit
	if limit <= 0 {
		limit = 100
	}
	if c.findPageSize > 0 && c.findPageSize < limit {
		limit = c.findPageSize
	}
	keys := slices.Sorted(maps.Keys(c.docs))
	var out []model.Connection
	var lastKey string
	var next string
	for _, k := range keys {
		if q.After != "" && k <= q.After {
			continue
		}
		if len(out) == limit {
			next = lastKey
			break
		}
		out = append(out, c.docs[k])
		lastKey = k
	}
	return out, next, nil
}

type recordingCloud struct {
	regions         []string
	volumesByRegion map[string][]cloud.Volume
	volErrByRegion  map[string]error
	instsByRegion   map[string][]cloud.Instance

	describeVolIDs  [][]string
	describeInstIDs [][]string
	describeByTags  int
}

func (c *recordingCloud) Regions(_ context.Context, _ string) ([]string, error) {
	return c.regions, nil
}

func (c *recordingCloud) DescribeVolumes(_ context.Context, _, region string, ids []string, _ cloud.Page) ([]cloud.Volume, string, error) {
	c.describeVolIDs = append(c.describeVolIDs, slices.Clone(ids))
	if err := c.volErrByRegion[region]; err != nil {
		return nil, "", err
	}
	all := c.volumesByRegion[region]
	if len(ids) == 0 {
		return all, "", nil
	}
	want := map[string]bool{}
	for _, id := range ids {
		want[id] = true
	}
	var out []cloud.Volume
	for _, v := range all {
		if want[v.ID] {
			out = append(out, v)
		}
	}
	return out, "", nil
}

func (c *recordingCloud) DescribeVolumesByTags(_ context.Context, _, region string, tags map[string]string, _ cloud.Page) ([]cloud.Volume, string, error) {
	c.describeByTags++
	if err := c.volErrByRegion[region]; err != nil {
		return nil, "", err
	}
	var out []cloud.Volume
	for _, v := range c.volumesByRegion[region] {
		match := true
		for _, k := range slices.Sorted(maps.Keys(tags)) {
			if v.Tags[k] != tags[k] {
				match = false
				break
			}
		}
		if match {
			out = append(out, v)
		}
	}
	return out, "", nil
}

func (c *recordingCloud) DescribeInstances(_ context.Context, _, region string, ids []string, _ cloud.Page) ([]cloud.Instance, string, error) {
	c.describeInstIDs = append(c.describeInstIDs, slices.Clone(ids))
	all := c.instsByRegion[region]
	if len(ids) == 0 {
		return all, "", nil
	}
	want := map[string]bool{}
	for _, id := range ids {
		want[id] = true
	}
	var out []cloud.Instance
	for _, inst := range all {
		if want[inst.ID] {
			out = append(out, inst)
		}
	}
	return out, "", nil
}

func hasCond(conds []parsedCond, field, op string) (parsedCond, bool) {
	for _, c := range conds {
		if c.field == field && c.op == op {
			return c, true
		}
	}
	return parsedCond{}, false
}

func hasAnyCondField(conds []parsedCond, field string) bool {
	for _, c := range conds {
		if c.field == field {
			return true
		}
	}
	return false
}

// --- Tests ---

func TestDiscoverEndToEnd(t *testing.T) {
	baseTime := time.Unix(10000, 0).UTC()
	storeNow := baseTime.Add(5 * time.Minute) // deliberately skewed from runtime clock
	acct := "acct-alpha"

	vs := newFakeVolumeStore(storeNow)
	vs.findPageSize = 3 // force multi-page cursor pagination

	// Unchanged volume (old UpdatedAt must NOT cause sweep or write).
	vs.seed(model.Volume{
		Account: acct, ID: "vol-unchanged", Region: "us-east-1",
		SizeGiB: 100, Type: "gp3", IOPS: 3000, Throughput: 125,
		AttachedTo: "i-1", InstanceType: "m5.large", Status: model.StatusMonitored,
		CreatedAt: storeNow.Add(-1 * time.Hour), UpdatedAt: storeNow.Add(-1 * time.Hour), Rev: 2,
	})
	// Changed volume whose rev was bumped by utilization collector.
	vs.seed(model.Volume{
		Account: acct, ID: "vol-changed", Region: "us-east-1",
		SizeGiB: 100, Type: "gp3", IOPS: 3000, Throughput: 125,
		AttachedTo: "i-1", InstanceType: "m5.large", Status: model.StatusMonitored,
		CreatedAt: storeNow.Add(-1 * time.Hour), UpdatedAt: storeNow.Add(-1 * time.Hour), Rev: 42,
	})
	// Disappeared old volume in cleanly-scanned region -> must be swept.
	vs.seed(model.Volume{
		Account: acct, ID: "vol-gone-old", Region: "us-east-1",
		SizeGiB: 50, Type: "gp3", IOPS: 3000, Throughput: 125,
		Status: model.StatusDetached, CreatedAt: storeNow.Add(-10 * time.Minute), Rev: 1,
	})
	// Disappeared newly created volume within sweepGracePeriod -> must NOT be swept.
	vs.seed(model.Volume{
		Account: acct, ID: "vol-gone-young", Region: "us-east-1",
		SizeGiB: 50, Type: "gp3", IOPS: 3000, Throughput: 125,
		Status: model.StatusDetached, CreatedAt: storeNow.Add(-30 * time.Second), Rev: 1,
	})
	// Disappeared volumes in failed & unauthorized regions -> must NOT be swept.
	vs.seed(model.Volume{
		Account: acct, ID: "vol-in-failed", Region: "ap-east-1",
		SizeGiB: 50, Status: model.StatusDetached, CreatedAt: storeNow.Add(-1 * time.Hour),
	})
	vs.seed(model.Volume{
		Account: acct, ID: "vol-in-unauth", Region: "eu-west-1",
		SizeGiB: 50, Status: model.StatusDetached, CreatedAt: storeNow.Add(-1 * time.Hour),
	})
	// Protected statuses absent from cloud -> must NOT be swept.
	vs.seed(model.Volume{
		Account: acct, ID: "vol-managed", Region: "us-east-1",
		SizeGiB: 60, IOPS: 3000, Throughput: 125,
		ArrayID: "act-2", Members: 2, Status: model.StatusManaged,
		CreatedAt: storeNow.Add(-1 * time.Hour),
	})
	vs.seed(model.Volume{
		Account: acct, ID: "vol-migrating", Region: "us-east-1",
		SizeGiB: 80, Status: model.StatusMigrating,
		CreatedAt: storeNow.Add(-1 * time.Hour),
	})
	vs.seed(model.Volume{
		Account: acct, ID: "vol-deleted", Region: "us-east-1",
		SizeGiB: 80, Status: model.StatusDeleted,
		CreatedAt: storeNow.Add(-1 * time.Hour),
	})
	// Current array members for vol-managed (grown from 30->50 each, gp3 floor 3000 IOPS / 125 MB/s).
	vs.seed(model.Volume{
		Account: acct, ID: "vol-m1", Region: "us-east-1",
		SizeGiB: 30, Type: "gp3", IOPS: 3000, Throughput: 125,
		AttachedTo: "i-1", InstanceType: "m5.large",
		SourceID: "vol-managed", ArrayID: "act-2", Status: model.StatusMember,
		CreatedAt: storeNow.Add(-30 * time.Minute),
	})
	vs.seed(model.Volume{
		Account: acct, ID: "vol-m2", Region: "us-east-1",
		SizeGiB: 30, Type: "gp3", IOPS: 3000, Throughput: 125,
		AttachedTo: "i-1", InstanceType: "m5.large",
		SourceID: "vol-managed", ArrayID: "act-2", Status: model.StatusMember,
		CreatedAt: storeNow.Add(-30 * time.Minute),
	})
	// Old-array member must be ignored in totals.
	vs.seed(model.Volume{
		Account: acct, ID: "vol-m-old", Region: "us-east-1",
		SizeGiB: 99, Type: "gp3", IOPS: 3000, Throughput: 125,
		SourceID: "vol-managed", ArrayID: "act-1", Status: model.StatusMember,
		CreatedAt: storeNow.Add(-30 * time.Minute),
	})

	cs := &fakeConnectionStore{
		findPageSize: 1,
		docs: map[string]model.Connection{
			volKey(acct, "i-1"): {Account: acct, Instance: "i-1"},
		},
	}

	fc := &recordingCloud{
		regions: []string{"us-east-1", "ap-east-1", "eu-west-1"},
		volumesByRegion: map[string][]cloud.Volume{
			"us-east-1": {
				{ID: "vol-unchanged", Region: "us-east-1", SizeGiB: 100, Type: "gp3", IOPS: 3000, Throughput: 125, AttachedTo: "i-1"},
				{ID: "vol-changed", Region: "us-east-1", SizeGiB: 200, Type: "gp3", IOPS: 3000, Throughput: 125, AttachedTo: "i-1"},
				{ID: "vol-new", Region: "us-east-1", SizeGiB: 40, Type: "gp3", IOPS: 3000, Throughput: 125, AttachedTo: ""},
				{ID: "vol-m1", Region: "us-east-1", SizeGiB: 50, Type: "gp3", IOPS: 3000, Throughput: 125, AttachedTo: "i-1", Tags: map[string]string{cloud.TagSource: "vol-managed", cloud.TagArray: "act-2"}},
				{ID: "vol-m2", Region: "us-east-1", SizeGiB: 50, Type: "gp3", IOPS: 3000, Throughput: 125, AttachedTo: "i-1", Tags: map[string]string{cloud.TagSource: "vol-managed", cloud.TagArray: "act-2"}},
				{ID: "vol-m-old", Region: "us-east-1", SizeGiB: 99, Type: "gp3", IOPS: 3000, Throughput: 125, Tags: map[string]string{cloud.TagSource: "vol-managed", cloud.TagArray: "act-1"}},
			},
		},
		instsByRegion: map[string][]cloud.Instance{
			"us-east-1": {{ID: "i-1", Region: "us-east-1", Type: "m5.large"}},
		},
		volErrByRegion: map[string]error{
			"ap-east-1": cloud.ErrUnavailable,
			"eu-west-1": cloud.ErrUnauthorized,
		},
	}

	d := &Discovery{
		volumes:     vs,
		connections: cs,
		cloud:       fc,
		rt:          &fakeRuntime{now: baseTime},
	}

	if err := d.discover(context.Background(), acct, scope{}); err != nil {
		t.Fatalf("discover() failed: %v", err)
	}

	// Prefetched in pages; zero per-volume Gets.
	if len(vs.getCalls) != 0 || cs.getCalls != 0 {
		t.Fatalf("expected 0 Get calls, got volumes=%d conns=%d", len(vs.getCalls), cs.getCalls)
	}
	if len(vs.findCalls) < 2 {
		t.Fatalf("expected paginated volume Find calls, got %d", len(vs.findCalls))
	}
	if vs.findCalls[0].limit != store.MaxFindLimit {
		t.Fatalf("expected Find limit %d, got %d", store.MaxFindLimit, vs.findCalls[0].limit)
	}

	// Inspect emitted bulk ops.
	opsByID := map[string][]parsedOp{}
	for _, op := range vs.bulkOps {
		id := op.id
		if id == "" {
			id = op.doc["id"].s
		}
		opsByID[id] = append(opsByID[id], op)
	}

	// Unchanged volume skipped completely.
	if _, wrote := opsByID["vol-unchanged"]; wrote {
		t.Fatalf("unchanged volume should not be written, got %+v", opsByID["vol-unchanged"])
	}
	// New volume conditionally inserted with Missing("rev").
	newOps := opsByID["vol-new"]
	if len(newOps) != 1 || newOps[0].kind != "put" {
		t.Fatalf("expected 1 put for vol-new, got %+v", newOps)
	}
	if _, ok := hasCond(newOps[0].conds, "rev", "notexists"); !ok {
		t.Fatalf("expected Missing('rev') guard on insert, got %+v", newOps[0].conds)
	}
	// Changed volume updated with field-level Update guarded by status (NOT rev).
	chOps := opsByID["vol-changed"]
	if len(chOps) != 1 || chOps[0].kind != "update" {
		t.Fatalf("expected 1 update for vol-changed, got %+v", chOps)
	}
	if c, ok := hasCond(chOps[0].conds, "status", "eq"); !ok || c.v.s != string(model.StatusMonitored) {
		t.Fatalf("expected Eq('status', monitored) guard, got %+v", chOps[0].conds)
	}
	if hasAnyCondField(chOps[0].conds, "rev") {
		t.Fatalf("update must not guard on rev: %+v", chOps[0].conds)
	}
	if len(chOps[0].set) != 1 || chOps[0].set["size_gib"].i != 200 {
		t.Fatalf("expected minimal set {size_gib:200}, got %+v", chOps[0].set)
	}
	if got := vs.docs[volKey(acct, "vol-changed")].SizeGiB; got != 200 {
		t.Fatalf("vol-changed size_gib = %d, want 200 (rev bump must not block)", got)
	}

	// Sweep checks.
	goneOldOps := opsByID["vol-gone-old"]
	if len(goneOldOps) != 1 || goneOldOps[0].kind != "update" {
		t.Fatalf("expected 1 sweep update for vol-gone-old, got %+v", goneOldOps)
	}
	if c, ok := hasCond(goneOldOps[0].conds, "created_at", "olderthan"); !ok || time.Duration(c.v.i) != sweepGracePeriod {
		t.Fatalf("expected OlderThan(created_at, %v), got %+v", sweepGracePeriod, goneOldOps[0].conds)
	}
	if got := vs.docs[volKey(acct, "vol-gone-old")].Status; got != model.StatusDeleted {
		t.Fatalf("vol-gone-old status = %q, want deleted", got)
	}
	// Young volume guarded by OlderThan and remains detached.
	if got := vs.docs[volKey(acct, "vol-gone-young")].Status; got != model.StatusDetached {
		t.Fatalf("vol-gone-young status = %q, want detached (protected by grace period)", got)
	}
	// Volumes in failed/unauthorized regions and protected statuses untouched.
	for _, id := range []string{"vol-in-failed", "vol-in-unauth", "vol-migrating", "vol-deleted"} {
		if _, wrote := opsByID[id]; wrote {
			t.Fatalf("%s should not have been touched, got %+v", id, opsByID[id])
		}
	}

	// Managed volume totals: only size_gib updated (never iops/throughput).
	mgrOps := opsByID["vol-managed"]
	if len(mgrOps) != 1 || mgrOps[0].kind != "update" {
		t.Fatalf("expected 1 totals update for vol-managed, got %+v", mgrOps)
	}
	if len(mgrOps[0].set) != 1 || mgrOps[0].set["size_gib"].i != 100 {
		t.Fatalf("expected totals set {size_gib:100} only, got %+v", mgrOps[0].set)
	}
	mgr := vs.docs[volKey(acct, "vol-managed")]
	if mgr.SizeGiB != 100 || mgr.IOPS != 3000 || mgr.Throughput != 125 {
		t.Fatalf("managed totals unexpected: size=%d iops=%d thr=%d", mgr.SizeGiB, mgr.IOPS, mgr.Throughput)
	}
}

func TestDiscoverIncrementalCacheSync(t *testing.T) {
	t0 := time.Unix(20000, 0).UTC()
	t1 := t0.Add(5 * time.Minute)
	t2 := t1.Add(5 * time.Minute)
	acct := "acct-cache"

	vs := newFakeVolumeStore(t1)
	vs.seed(model.Volume{
		Account: acct, ID: "vol-stable", Region: "us-east-1",
		SizeGiB: 100, Type: "gp3", IOPS: 3000, Throughput: 125,
		Status: model.StatusDetached, CreatedAt: t0, UpdatedAt: t0, Rev: 1,
	})
	vs.seed(model.Volume{
		Account: acct, ID: "vol-edited", Region: "us-east-1",
		SizeGiB: 100, Type: "gp3", IOPS: 3000, Throughput: 125,
		Status: model.StatusDetached, CreatedAt: t0, UpdatedAt: t1, Rev: 1,
	})
	vs.seed(model.Volume{
		Account: acct, ID: "vol-retiring", Region: "us-east-1",
		SizeGiB: 100, Type: "gp3", IOPS: 3000, Throughput: 125,
		Status: model.StatusDetached, CreatedAt: t0, UpdatedAt: t0, Rev: 1,
	})

	fc := &recordingCloud{
		regions: []string{"us-east-1"},
		volumesByRegion: map[string][]cloud.Volume{
			"us-east-1": {
				{ID: "vol-stable", Region: "us-east-1", SizeGiB: 100, Type: "gp3", IOPS: 3000, Throughput: 125},
				{ID: "vol-edited", Region: "us-east-1", SizeGiB: 100, Type: "gp3", IOPS: 3000, Throughput: 125},
				{ID: "vol-retiring", Region: "us-east-1", SizeGiB: 100, Type: "gp3", IOPS: 3000, Throughput: 125},
			},
		},
	}

	d := &Discovery{
		volumes:     vs,
		connections: &fakeConnectionStore{docs: map[string]model.Connection{}},
		cloud:       fc,
		rt:          &fakeRuntime{now: t1},
	}

	// Run 1: must query Ne("status", StatusDeleted).
	if err := d.discover(context.Background(), acct, scope{}); err != nil {
		t.Fatalf("run 1 failed: %v", err)
	}
	if len(vs.findCalls) != 1 {
		t.Fatalf("expected 1 Find on run 1, got %d", len(vs.findCalls))
	}
	if c, ok := hasCond(vs.findCalls[0].where, "status", "ne"); !ok || c.v.s != string(model.StatusDeleted) {
		t.Fatalf("run 1 expected Ne(status, deleted), got %+v", vs.findCalls[0].where)
	}
	if d.cache[acct] == nil || !d.cache[acct].maxUpdatedAt.Equal(t1) {
		t.Fatalf("expected maxUpdatedAt=%v after run 1, got %+v", t1, d.cache[acct])
	}

	// Mutate store externally between runs: update vol-edited and delete vol-retiring at t2.
	vs.now = t2
	edited := vs.docs[volKey(acct, "vol-edited")]
	edited.SizeGiB = 250
	edited.UpdatedAt = t2
	edited.Rev++
	vs.docs[volKey(acct, "vol-edited")] = edited

	retiring := vs.docs[volKey(acct, "vol-retiring")]
	retiring.Status = model.StatusDeleted
	retiring.UpdatedAt = t2
	retiring.Rev++
	vs.docs[volKey(acct, "vol-retiring")] = retiring

	// Cloud now reflects edited volume's new size and no longer lists retired volume.
	fc.volumesByRegion["us-east-1"] = []cloud.Volume{
		{ID: "vol-stable", Region: "us-east-1", SizeGiB: 100, Type: "gp3", IOPS: 3000, Throughput: 125},
		{ID: "vol-edited", Region: "us-east-1", SizeGiB: 250, Type: "gp3", IOPS: 3000, Throughput: 125},
	}

	vs.findCalls = nil
	vs.bulkOps = nil

	// Run 2: must query Gte("updated_at", t1) and merge updates & deletes into cache.
	if err := d.discover(context.Background(), acct, scope{}); err != nil {
		t.Fatalf("run 2 failed: %v", err)
	}
	if len(vs.findCalls) != 1 {
		t.Fatalf("expected 1 Find on run 2, got %d", len(vs.findCalls))
	}
	if c, ok := hasCond(vs.findCalls[0].where, "updated_at", "gte"); !ok || c.v.i != t1.UnixNano() {
		t.Fatalf("run 2 expected Gte(updated_at, %v), got %+v", t1, vs.findCalls[0].where)
	}
	if !d.cache[acct].maxUpdatedAt.Equal(t2) {
		t.Fatalf("expected maxUpdatedAt=%v after run 2, got %v", t2, d.cache[acct].maxUpdatedAt)
	}
	if got := d.cache[acct].vols["vol-edited"]; got.SizeGiB != 250 {
		t.Fatalf("expected cached vol-edited size 250, got %+v", got)
	}
	if _, stillPresent := d.cache[acct].vols["vol-retiring"]; stillPresent {
		t.Fatal("expected deleted vol-retiring to be evicted from cache")
	}
	if _, ok := d.cache[acct].vols["vol-stable"]; !ok {
		t.Fatal("expected untouched vol-stable to remain in cache")
	}
	// Neither vol-stable nor vol-edited required a write on run 2.
	if len(vs.bulkOps) != 0 {
		t.Fatalf("expected 0 writes on run 2, got %+v", vs.bulkOps)
	}
}

func TestFlushBulkBatchingRetryAndConflictResolution(t *testing.T) {
	now := time.Unix(30000, 0).UTC()
	acct := "acct-bulk"

	vs := newFakeVolumeStore(now)
	vs.seed(model.Volume{
		Account: acct, ID: "vol-lag-del", Region: "us-east-1",
		SizeGiB: 100, Type: "gp3", IOPS: 3000, Throughput: 125,
		Status: model.StatusDeleted, CreatedAt: now.Add(-1 * time.Hour), Rev: 5,
	})
	// Simulate concurrent statuswriter inserting a member stub before batch 1 runs.
	stubInserted := false
	vs.beforeBulk = func(ops []parsedOp) {
		if stubInserted {
			return
		}
		stubInserted = true
		vs.seed(model.Volume{
			Account: acct, ID: "vol-stub", Region: "us-east-1",
			AttachedTo: "i-1", InstanceType: "m5.large",
			SourceID: "vol-src", ArrayID: "act-2", Status: model.StatusMember,
			CreatedAt: now, Rev: 1,
		})
	}
	// Fail first whole batch with ErrUnavailable, second with ErrTimeout.
	vs.bulkErrQueue = []error{store.ErrUnavailable, store.ErrTimeout}
	// Fail one item with ErrUnavailable then ErrTimeout before succeeding.
	vs.itemErrQueue = map[string][]error{
		"vol-0": {store.ErrUnavailable, store.ErrTimeout},
	}

	const total = store.MaxBulkOps + 5
	items := make([]bulkItem, 0, total)
	existingByID := map[string]model.Volume{}
	for i := 0; i < total; i++ {
		id := fmt.Sprintf("vol-%d", i)
		if i == 1 {
			id = "vol-stub"
		} else if i == 2 {
			id = "vol-lag-del"
		}
		cv := cloud.Volume{ID: id, Region: "us-east-1", SizeGiB: 40, Type: "gp3", IOPS: 3000, Throughput: 125}
		if id == "vol-stub" {
			cv.AttachedTo = "i-1"
			cv.Tags = map[string]string{cloud.TagSource: "vol-src", cloud.TagArray: "act-2"}
		}
		rec := buildNewVolume(acct, cv, "m5.large", true)
		existingByID[id] = rec
		items = append(items, bulkItem{
			op:        store.PutOp(rec, store.Missing("rev")),
			isInsert:  true,
			cloudVol:  cv,
			instType:  "m5.large",
			connected: true,
		})
	}

	d := &Discovery{volumes: vs, rt: &fakeRuntime{now: now}}
	if _, err := d.flushBulk(context.Background(), acct, items, existingByID); err != nil {
		t.Fatalf("flushBulk() failed: %v", err)
	}

	// Verify batch sizes:
	// - batch 1: 500 (ErrUnavailable) -> 500 (ErrTimeout) -> 500 (ok, vol-0 ErrUnavailable, 2 conflicts)
	// - retry item vol-0: 1 (ErrTimeout) -> 1 (ok)
	// - conflict resolution for vol-stub: 1 update
	// - batch 2: 5 (ok)
	wantSizes := []int{500, 500, 500, 1, 1, 1, 5}
	if !slices.Equal(vs.bulkBatchSizes, wantSizes) {
		t.Fatalf("bulkBatchSizes = %v, want %v", vs.bulkBatchSizes, wantSizes)
	}

	// Both conflicts resolved via Get.
	wantGets := []string{acct + ":vol-stub", acct + ":vol-lag-del"}
	if !slices.Equal(vs.getCalls, wantGets) {
		t.Fatalf("conflict getCalls = %v, want %v", vs.getCalls, wantGets)
	}

	// Concurrent stub was populated with cloud attributes (not clobbered).
	stub := vs.docs[volKey(acct, "vol-stub")]
	if stub.Status != model.StatusMember || stub.SizeGiB != 40 || stub.Type != "gp3" || stub.IOPS != 3000 || stub.Throughput != 125 {
		t.Fatalf("vol-stub unexpected state: %+v", stub)
	}
	if existingByID["vol-stub"].SizeGiB != 40 || existingByID["vol-stub"].Status != model.StatusMember {
		t.Fatalf("existingByID[vol-stub] not updated: %+v", existingByID["vol-stub"])
	}

	// Lagging deleted record was NOT resurrected.
	if got := vs.docs[volKey(acct, "vol-lag-del")].Status; got != model.StatusDeleted {
		t.Fatalf("vol-lag-del resurrected to %q", got)
	}
	if got := existingByID["vol-lag-del"].Status; got != model.StatusDeleted {
		t.Fatalf("existingByID[vol-lag-del] = %q, want deleted", got)
	}
}

func TestDiscoverRefresh(t *testing.T) {
	now := time.Unix(40000, 0).UTC()
	acct := "acct-refresh"

	t.Run("targeted_refresh_updates_totals_when_grown", func(t *testing.T) {
		vs := newFakeVolumeStore(now)
		vs.seed(model.Volume{
			Account: acct, ID: "vol-src", Region: "us-east-1",
			SizeGiB: 60, IOPS: 3000, Throughput: 125,
			ArrayID: "act-2", Members: 2, Status: model.StatusManaged,
		})
		vs.seed(model.Volume{
			Account: acct, ID: "vol-m1", Region: "us-east-1",
			SizeGiB: 30, Type: "gp3", IOPS: 3000, Throughput: 125,
			AttachedTo: "i-1", SourceID: "vol-src", ArrayID: "act-2", Status: model.StatusMember,
		})
		vs.seed(model.Volume{
			Account: acct, ID: "vol-m2", Region: "us-east-1",
			SizeGiB: 30, Type: "gp3", IOPS: 3000, Throughput: 125,
			AttachedTo: "i-1", SourceID: "vol-src", ArrayID: "act-2", Status: model.StatusMember,
		})

		fc := &recordingCloud{
			volumesByRegion: map[string][]cloud.Volume{
				"us-east-1": {
					{ID: "vol-m1", Region: "us-east-1", SizeGiB: 50, Type: "gp3", IOPS: 3000, Throughput: 125, AttachedTo: "i-1", Tags: map[string]string{cloud.TagSource: "vol-src", cloud.TagArray: "act-2"}},
					{ID: "vol-m2", Region: "us-east-1", SizeGiB: 50, Type: "gp3", IOPS: 3000, Throughput: 125, AttachedTo: "i-1", Tags: map[string]string{cloud.TagSource: "vol-src", cloud.TagArray: "act-2"}},
				},
			},
			instsByRegion: map[string][]cloud.Instance{
				"us-east-1": {
					{ID: "i-1", Region: "us-east-1", Type: "m5.large"},
					{ID: "i-other", Region: "us-east-1", Type: "c5.large"},
				},
			},
		}

		d := &Discovery{volumes: vs, cloud: fc, rt: &fakeRuntime{now: now}}
		err := d.discover(context.Background(), acct, scope{region: "us-east-1", source: "vol-src"})
		if err != nil {
			t.Fatalf("discoverRefresh failed: %v", err)
		}

		// Must use DescribeVolumes(memberIDs) and DescribeInstances(attachedIDs), NOT DescribeVolumesByTags.
		if fc.describeByTags != 0 {
			t.Fatalf("expected 0 DescribeVolumesByTags calls, got %d", fc.describeByTags)
		}
		if len(fc.describeVolIDs) != 1 || !slices.Equal(fc.describeVolIDs[0], []string{"vol-m1", "vol-m2"}) {
			t.Fatalf("unexpected DescribeVolumes IDs: %v", fc.describeVolIDs)
		}
		if len(fc.describeInstIDs) != 1 || !slices.Equal(fc.describeInstIDs[0], []string{"i-1"}) {
			t.Fatalf("unexpected DescribeInstances IDs: %v", fc.describeInstIDs)
		}
		// Managed volume updated to 100 GiB only.
		if len(vs.updateCalls) != 1 || vs.updateCalls[0].id != "vol-src" {
			t.Fatalf("expected 1 Update on vol-src, got %+v", vs.updateCalls)
		}
		if len(vs.updateCalls[0].set) != 1 || vs.updateCalls[0].set["size_gib"] != 100 {
			t.Fatalf("expected {size_gib:100}, got %+v", vs.updateCalls[0].set)
		}
		if got := vs.docs[volKey(acct, "vol-src")]; got.SizeGiB != 100 || got.IOPS != 3000 || got.Throughput != 125 {
			t.Fatalf("unexpected vol-src state: %+v", got)
		}
	})

	t.Run("targeted_refresh_skips_update_when_unchanged", func(t *testing.T) {
		vs := newFakeVolumeStore(now)
		vs.seed(model.Volume{
			Account: acct, ID: "vol-src", Region: "us-east-1",
			SizeGiB: 60, IOPS: 3000, Throughput: 125,
			ArrayID: "act-2", Members: 2, Status: model.StatusManaged,
		})
		vs.seed(model.Volume{
			Account: acct, ID: "vol-m1", Region: "us-east-1",
			SizeGiB: 30, Type: "gp3", IOPS: 3000, Throughput: 125,
			AttachedTo: "i-1", InstanceType: "m5.large", SourceID: "vol-src", ArrayID: "act-2", Status: model.StatusMember,
		})
		vs.seed(model.Volume{
			Account: acct, ID: "vol-m2", Region: "us-east-1",
			SizeGiB: 30, Type: "gp3", IOPS: 3000, Throughput: 125,
			AttachedTo: "i-1", InstanceType: "m5.large", SourceID: "vol-src", ArrayID: "act-2", Status: model.StatusMember,
		})
		fc := &recordingCloud{
			volumesByRegion: map[string][]cloud.Volume{
				"us-east-1": {
					{ID: "vol-m1", Region: "us-east-1", SizeGiB: 30, Type: "gp3", IOPS: 3000, Throughput: 125, AttachedTo: "i-1", Tags: map[string]string{cloud.TagSource: "vol-src", cloud.TagArray: "act-2"}},
					{ID: "vol-m2", Region: "us-east-1", SizeGiB: 30, Type: "gp3", IOPS: 3000, Throughput: 125, AttachedTo: "i-1", Tags: map[string]string{cloud.TagSource: "vol-src", cloud.TagArray: "act-2"}},
				},
			},
			instsByRegion: map[string][]cloud.Instance{
				"us-east-1": {{ID: "i-1", Region: "us-east-1", Type: "m5.large"}},
			},
		}

		d := &Discovery{volumes: vs, cloud: fc, rt: &fakeRuntime{now: now}}
		if err := d.discover(context.Background(), acct, scope{region: "us-east-1", source: "vol-src"}); err != nil {
			t.Fatalf("discoverRefresh failed: %v", err)
		}
		if len(vs.updateCalls) != 0 {
			t.Fatalf("expected 0 updates when sizes unchanged, got %+v", vs.updateCalls)
		}
		if len(vs.bulkOps) != 0 {
			t.Fatalf("expected 0 bulk writes when members unchanged, got %+v", vs.bulkOps)
		}
	})

	t.Run("falls_back_to_DescribeVolumesByTags_when_no_member_stubs", func(t *testing.T) {
		vs := newFakeVolumeStore(now)
		vs.seed(model.Volume{
			Account: acct, ID: "vol-src", Region: "us-east-1",
			SizeGiB: 60, IOPS: 3000, Throughput: 125,
			ArrayID: "act-2", Members: 1, Status: model.StatusManaged,
		})
		fc := &recordingCloud{
			volumesByRegion: map[string][]cloud.Volume{
				"us-east-1": {
					{ID: "vol-m1", Region: "us-east-1", SizeGiB: 80, Type: "gp3", IOPS: 3000, Throughput: 125, AttachedTo: "i-1", Tags: map[string]string{cloud.TagSource: "vol-src", cloud.TagArray: "act-2"}},
				},
			},
			instsByRegion: map[string][]cloud.Instance{
				"us-east-1": {{ID: "i-1", Region: "us-east-1", Type: "m5.large"}},
			},
		}

		d := &Discovery{volumes: vs, cloud: fc, rt: &fakeRuntime{now: now}}
		if err := d.discover(context.Background(), acct, scope{region: "us-east-1", source: "vol-src"}); err != nil {
			t.Fatalf("discoverRefresh failed: %v", err)
		}
		if fc.describeByTags != 1 {
			t.Fatalf("expected 1 DescribeVolumesByTags fallback call, got %d", fc.describeByTags)
		}
		if len(fc.describeVolIDs) != 0 {
			t.Fatalf("expected 0 DescribeVolumes calls on fallback, got %v", fc.describeVolIDs)
		}
		if got := vs.docs[volKey(acct, "vol-src")]; got.SizeGiB != 80 {
			t.Fatalf("expected vol-src updated to 80, got %+v", got)
		}
	})
}
