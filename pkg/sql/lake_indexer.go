package sql

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/sql/ast"
	"github.com/lynxbase/lynxdb/pkg/sql/lexer"
)

const (
	minLakeVBlockRows = 4096
	maxLakeVBlockRows = 65536
)

// LakeIndexerOpKind classifies compiled SQL introspection, DDL, and lifecycle
// operations targeting LakeIndexerManager.
type LakeIndexerOpKind uint8

const (
	LakeIndexerOpShow LakeIndexerOpKind = iota + 1
	LakeIndexerOpShowCreate
	LakeIndexerOpCreate
	LakeIndexerOpAlter
	LakeIndexerOpDrop
	LakeIndexerOpPause
	LakeIndexerOpResume
	LakeIndexerOpFlush
	LakeIndexerOpBackfill
)

// LakeIndexerCreateSpec holds the statically validated DDL clauses of a
// CREATE LAKE INDEXER statement without coupling pkg/sql to pkg/config.
type LakeIndexerCreateSpec struct {
	QueueType string // "kafka" or "sqs"

	// Kafka queue settings
	Brokers               []string
	Topic                 string
	GroupID               string
	StartOffset           string
	DLQTopic              string
	SASLMechanism         string
	SASLUsername          string
	SASLPassword          string // always "${VAR}" when non-empty
	TLSEnabled            bool
	TLSCAFile             string
	TLSCertFile           string
	TLSKeyFile            string
	TLSInsecureSkipVerify bool
	TLSKeyPEM             string // always "${VAR}" when non-empty

	// SQS queue settings
	QueueURL          string
	QueueRegion       string
	QueueEndpoint     string
	WaitTime          time.Duration
	VisibilityTimeout time.Duration
	HeartbeatInterval time.Duration
	MaxLeaseDuration  time.Duration
	QueueAnonymous    bool
	QueueAccessKeyID  string
	QueueSecretKey    string // always "${VAR}" when non-empty
	QueueSessionToken string // always "${VAR}" when non-empty

	// Shared queue settings
	QueueFormat         string
	MaxDeliveryAttempts int
	QueueCredentials    string

	// Source S3 settings
	SourceBucket         string
	SourcePrefix         string
	SourceRegion         string
	SourceEndpoint       string
	SourceForcePathStyle bool
	SourceAnonymous      bool
	SourceCredentials    string
	SourceAccessKeyID    string
	SourceSecretKey      string // always "${VAR}" when non-empty
	SourceSessionToken   string // always "${VAR}" when non-empty

	// Sidecar store settings
	SidecarStoreType      string // "local" or "s3"
	LocalDir              string
	SidecarBucket         string
	SidecarPrefix         string
	SidecarRegion         string
	SidecarEndpoint       string
	SidecarForcePathStyle bool
	SidecarAnonymous      bool
	SidecarCredentials    string
	SidecarAccessKeyID    string
	SidecarSecretKey      string // always "${VAR}" when non-empty
	SidecarSessionToken   string // always "${VAR}" when non-empty

	// Settings
	Settings []LakeIndexerSetting
}

// Clone returns a deep copy of s.
func (s LakeIndexerCreateSpec) Clone() LakeIndexerCreateSpec {
	cp := s
	if len(s.Brokers) > 0 {
		cp.Brokers = slices.Clone(s.Brokers)
	}
	if len(s.Settings) > 0 {
		cp.Settings = make([]LakeIndexerSetting, len(s.Settings))
		for i, st := range s.Settings {
			cp.Settings[i] = st
			if len(st.Strs) > 0 {
				cp.Settings[i].Strs = slices.Clone(st.Strs)
			}
		}
	}

	return cp
}

// LakeIndexerSetting represents one validated key = value assignment in
// SETTINGS (...) or ALTER LAKE INDEXER <name> SET ...
type LakeIndexerSetting struct {
	Key   string
	Str   string
	Strs  []string
	Int   int64
	Float float64
	Bool  bool
}

// LakeIndexerOp carries a compiled SQL lake indexer introspection or DDL statement.
type LakeIndexerOp struct {
	Kind        LakeIndexerOpKind
	Name        string
	Like        string
	OrReplace   bool
	IfNotExists bool
	IfExists    bool
	Create      LakeIndexerCreateSpec
	Alter       []LakeIndexerSetting
}

// IsMutation reports whether op modifies state or triggers lifecycle actions
// requiring auth.ScopeAdmin.
func (op *LakeIndexerOp) IsMutation() bool {
	if op == nil {
		return false
	}
	switch op.Kind {
	case LakeIndexerOpShow, LakeIndexerOpShowCreate:
		return false
	default:
		return true
	}
}

// Clone returns an independent deep copy of op.
func (op *LakeIndexerOp) Clone() *LakeIndexerOp {
	if op == nil {
		return nil
	}
	cp := *op
	cp.Create = op.Create.Clone()
	if len(op.Alter) > 0 {
		cp.Alter = make([]LakeIndexerSetting, len(op.Alter))
		for i, a := range op.Alter {
			cp.Alter[i] = a
			if len(a.Strs) > 0 {
				cp.Alter[i].Strs = slices.Clone(a.Strs)
			}
		}
	}

	return &cp
}

func showLakeIndexersSchema() ir.Schema {
	return ir.ClosedSchema(
		ir.Column{Name: "name", Type: ir.String},
		ir.Column{Name: "origin", Type: ir.String},
		ir.Column{Name: "queue_type", Type: ir.String},
		ir.Column{Name: "state", Type: ir.String},
		ir.Column{Name: "in_flight", Type: ir.Int},
		ir.Column{Name: "total_lag", Type: ir.Int},
		ir.Column{Name: "files_indexed", Type: ir.Int},
		ir.Column{Name: "files_dlq", Type: ir.Int},
		ir.Column{Name: "manifest_epoch", Type: ir.Int},
	)
}

func showCreateLakeIndexerSchema() ir.Schema {
	return ir.ClosedSchema(ir.Column{Name: "statement", Type: ir.String})
}

func lakeIndexerMutationSchema() ir.Schema {
	return ir.ClosedSchema(
		ir.Column{Name: "indexer", Type: ir.String},
		ir.Column{Name: "status", Type: ir.String},
	)
}

func lakeIndexerBackfillSchema() ir.Schema {
	return ir.ClosedSchema(
		ir.Column{Name: "indexer", Type: ir.String},
		ir.Column{Name: "status", Type: ir.String},
		ir.Column{Name: "files_scanned", Type: ir.Int},
		ir.Column{Name: "files_indexed", Type: ir.Int},
		ir.Column{Name: "files_skipped_existing", Type: ir.Int},
		ir.Column{Name: "files_failed", Type: ir.Int},
	)
}

func lakeIndexerResult(schema ir.Schema, op *LakeIndexerOp) *Result {
	return &Result{
		Plan: &ir.Plan{
			Root: &ir.Values{Out: schema},
		},
		LakeIndexerOp: op,
	}
}

func isValidLakeIdent(name string) bool {
	if len(name) == 0 || len(name) > 128 {
		return false
	}
	for i := range len(name) {
		c := name[i]
		isAlnum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if i == 0 && !isAlnum {
			return false
		}
		if !isAlnum && c != '_' && c != '-' {
			return false
		}
	}

	return true
}

func compileShowLakeIndexers(s *ast.ShowLakeIndexersStmt) (*Result, error) {
	return lakeIndexerResult(showLakeIndexersSchema(), &LakeIndexerOp{
		Kind: LakeIndexerOpShow,
		Like: s.Like,
	}), nil
}

func compileShowCreateLakeIndexer(s *ast.ShowCreateLakeIndexerStmt) (*Result, error) {
	if !isValidLakeIdent(s.Name) {
		return nil, errAt(ErrSemantic, s, "invalid lake indexer name %q", s.Name)
	}

	return lakeIndexerResult(showCreateLakeIndexerSchema(), &LakeIndexerOp{
		Kind: LakeIndexerOpShowCreate,
		Name: s.Name,
	}), nil
}

func compileDropLakeIndexer(s *ast.DropLakeIndexerStmt) (*Result, error) {
	if !isValidLakeIdent(s.Name) {
		return nil, errAt(ErrSemantic, s, "invalid lake indexer name %q", s.Name)
	}

	return lakeIndexerResult(lakeIndexerMutationSchema(), &LakeIndexerOp{
		Kind:     LakeIndexerOpDrop,
		Name:     s.Name,
		IfExists: s.IfExists,
	}), nil
}

func compileSystemLakeIndexer(s *ast.SystemLakeIndexerStmt) (*Result, error) {
	if !isValidLakeIdent(s.Name) {
		return nil, errAt(ErrSemantic, s, "invalid lake indexer name %q", s.Name)
	}
	var kind LakeIndexerOpKind
	schema := lakeIndexerMutationSchema()
	switch s.Action {
	case "pause":
		kind = LakeIndexerOpPause
	case "resume":
		kind = LakeIndexerOpResume
	case "flush":
		kind = LakeIndexerOpFlush
	case "backfill":
		kind = LakeIndexerOpBackfill
		schema = lakeIndexerBackfillSchema()
	default:
		return nil, errAt(ErrSemantic, s, "unsupported SYSTEM LAKE INDEXER action %q", s.Action)
	}

	return lakeIndexerResult(schema, &LakeIndexerOp{
		Kind: kind,
		Name: s.Name,
	}), nil
}

func isLakeSecretKey(normKey string) bool {
	switch normKey {
	case "secret_access_key", "session_token",
		"sasl_password", "sasl.password", "password",
		"tls_key_pem", "tls.key_pem":
		return true
	default:
		return false
	}
}

func isValidEnvVarIdent(s string) bool {
	if len(s) == 0 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		isAlpha := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isAlpha {
			return false
		}
		if !isAlpha && !isDigit {
			return false
		}
	}

	return true
}

func isValidEventFormat(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "auto", "aws_eventbridge", "aws_s3_notification", "lynxdb_v1":
		return true
	default:
		return false
	}
}

// evalConfigString evaluates a string or env('VAR_NAME') expression for a DDL
// configuration key. Secret keys strictly forbid inline string literals and
// only accept env('VAR_NAME').
func evalConfigString(arg ast.NamedArg, isSecret bool) (string, error) {
	if call, ok := arg.Value.(*ast.CallExpr); ok && len(call.Qualifier()) == 0 && strings.EqualFold(call.Name, "env") {
		if call.Distinct || len(call.NamedArgs()) > 0 || len(call.Args) != 1 {
			return "", errAt(ErrSemantic, call, "env() requires exactly one string argument: env('VAR_NAME')")
		}
		lit, ok := call.Args[0].(*ast.StringLit)
		if !ok {
			return "", errAt(ErrSemantic, call.Args[0], "env() argument must be a string literal environment variable name")
		}
		varName := strings.TrimSpace(lit.Value)
		if !isValidEnvVarIdent(varName) {
			return "", errAt(ErrSemantic, call.Args[0], "invalid environment variable name %q in env()", lit.Value)
		}

		return "${" + varName + "}", nil
	}

	if isSecret {
		e := errPos(ErrSemantic, arg.Start, arg.End,
			"inline secret literal for %q is not allowed in SQL; reference a named credential profile via credentials = '<name>' or use env('VAR_NAME')",
			arg.Name)
		e.Hint = "use credentials = '<profile>' or env('VAR_NAME')"

		return "", e
	}

	lit, ok := arg.Value.(*ast.StringLit)
	if !ok {
		return "", errPos(ErrType, arg.Start, arg.End, "setting %q expects a string literal or env('VAR_NAME')", arg.Name)
	}

	return lit.Value, nil
}

func evalConfigStringList(arg ast.NamedArg) ([]string, error) {
	if arr, ok := arg.Value.(*ast.ArrayLit); ok {
		out := make([]string, 0, len(arr.Elems))
		for _, el := range arr.Elems {
			sl, ok := el.(*ast.StringLit)
			if !ok {
				return nil, errAt(ErrType, el, "setting %q array elements must be string literals", arg.Name)
			}
			if v := strings.TrimSpace(sl.Value); v != "" {
				out = append(out, v)
			}
		}

		return out, nil
	}
	raw, err := evalConfigString(arg, false)
	if err != nil {
		return nil, err
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if v := strings.TrimSpace(p); v != "" {
			out = append(out, v)
		}
	}

	return out, nil
}

func evalConfigBool(arg ast.NamedArg) (bool, error) {
	bl, ok := arg.Value.(*ast.BoolLit)
	if !ok {
		return false, errPos(ErrType, arg.Start, arg.End, "setting %q expects a boolean literal (true or false)", arg.Name)
	}

	return bl.Value, nil
}

func evalConfigInt(arg ast.NamedArg) (int64, error) {
	switch v := arg.Value.(type) {
	case *ast.IntLit:
		if v.Overflow {
			return 0, errPos(ErrSemantic, arg.Start, arg.End, "integer overflow in setting %q", arg.Name)
		}

		return v.Value, nil
	case *ast.UnaryExpr:
		if v.Op == ast.UnaryMinus && isMinInt64Magnitude(v.Expr) {
			return math.MinInt64, nil
		}
		if il, ok := v.Expr.(*ast.IntLit); ok && !il.Overflow {
			switch v.Op {
			case ast.UnaryPlus:
				return il.Value, nil
			case ast.UnaryMinus:
				return -il.Value, nil
			}
		}
	}

	return 0, errPos(ErrType, arg.Start, arg.End, "setting %q expects an integer literal", arg.Name)
}

func evalConfigFloat(arg ast.NamedArg) (float64, error) {
	switch v := arg.Value.(type) {
	case *ast.FloatLit:
		return v.Value, nil
	case *ast.IntLit:
		if v.Overflow {
			return 0, errPos(ErrSemantic, arg.Start, arg.End, "numeric overflow in setting %q", arg.Name)
		}

		return float64(v.Value), nil
	case *ast.UnaryExpr:
		if v.Op == ast.UnaryMinus && isMinInt64Magnitude(v.Expr) {
			return float64(math.MinInt64), nil
		}
		switch inner := v.Expr.(type) {
		case *ast.FloatLit:
			if v.Op == ast.UnaryMinus {
				return -inner.Value, nil
			}
			if v.Op == ast.UnaryPlus {
				return inner.Value, nil
			}
		case *ast.IntLit:
			if !inner.Overflow {
				if v.Op == ast.UnaryMinus {
					return -float64(inner.Value), nil
				}
				if v.Op == ast.UnaryPlus {
					return float64(inner.Value), nil
				}
			}
		}
	}

	return 0, errPos(ErrType, arg.Start, arg.End, "setting %q expects a numeric literal", arg.Name)
}

func evalConfigDuration(arg ast.NamedArg) (time.Duration, error) {
	raw, err := evalConfigString(arg, false)
	if err != nil {
		return 0, err
	}
	d, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil || d <= 0 {
		return 0, errPos(ErrSemantic, arg.Start, arg.End, "setting %q expects a positive duration string (for example '10s' or '5m')", arg.Name)
	}

	return d, nil
}

func parseLakeByteSize(raw string) (int64, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return 0, fmt.Errorf("empty byte size")
	}
	mult := int64(1)
	switch {
	case strings.HasSuffix(s, "tib"):
		mult, s = 1<<40, s[:len(s)-3]
	case strings.HasSuffix(s, "tb"):
		mult, s = 1<<40, s[:len(s)-2]
	case strings.HasSuffix(s, "gib"):
		mult, s = 1<<30, s[:len(s)-3]
	case strings.HasSuffix(s, "gb"):
		mult, s = 1<<30, s[:len(s)-2]
	case strings.HasSuffix(s, "mib"):
		mult, s = 1<<20, s[:len(s)-3]
	case strings.HasSuffix(s, "mb"):
		mult, s = 1<<20, s[:len(s)-2]
	case strings.HasSuffix(s, "kib"):
		mult, s = 1<<10, s[:len(s)-3]
	case strings.HasSuffix(s, "kb"):
		mult, s = 1<<10, s[:len(s)-2]
	case strings.HasSuffix(s, "b"):
		mult, s = 1, s[:len(s)-1]
	}
	s = strings.TrimSpace(s)
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
		return 0, fmt.Errorf("invalid byte size %q", raw)
	}
	prod := v * float64(mult)
	if prod > float64(math.MaxInt64) {
		return 0, fmt.Errorf("byte size %q overflows int64", raw)
	}

	return int64(prod), nil
}

func evalConfigByteSize(arg ast.NamedArg) (int64, error) {
	if il, ok := arg.Value.(*ast.IntLit); ok && !il.Overflow {
		if il.Value <= 0 {
			return 0, errPos(ErrSemantic, arg.Start, arg.End, "setting %q must be positive", arg.Name)
		}

		return il.Value, nil
	}
	raw, err := evalConfigString(arg, false)
	if err != nil {
		return 0, err
	}
	bs, perr := parseLakeByteSize(raw)
	if perr != nil || bs <= 0 {
		return 0, errPos(ErrSemantic, arg.Start, arg.End, "invalid byte size %q for setting %q", raw, arg.Name)
	}

	return bs, nil
}

func checkNoDuplicateKeys(args []ast.NamedArg, clause string) error {
	seen := make(map[string]lexer.Pos, len(args))
	for _, a := range args {
		k := strings.ToLower(strings.TrimSpace(a.Name))
		if _, dup := seen[k]; dup {
			return errPos(ErrSemantic, a.Start, a.End, "duplicate setting %q in %s", a.Name, clause)
		}
		seen[k] = a.Start
	}

	return nil
}

func compileCreateLakeIndexer(s *ast.CreateLakeIndexerStmt) (*Result, error) {
	if !isValidLakeIdent(s.Name) {
		return nil, errAt(ErrSemantic, s, "invalid lake indexer name %q", s.Name)
	}
	if s.OrReplace && s.IfNotExists {
		return nil, errAt(ErrSemantic, s, "OR REPLACE and IF NOT EXISTS cannot be combined in CREATE LAKE INDEXER")
	}

	spec := LakeIndexerCreateSpec{
		QueueType:        s.QueueType,
		SidecarStoreType: s.SidecarStoreType,
	}

	// 1. SOURCE (KAFKA | SQS)
	if err := checkNoDuplicateKeys(s.QueueArgs, "SOURCE "+strings.ToUpper(s.QueueType)); err != nil {
		return nil, err
	}
	switch s.QueueType {
	case "kafka":
		for _, a := range s.QueueArgs {
			k := strings.ToLower(strings.TrimSpace(a.Name))
			if isLakeSecretKey(k) {
				val, err := evalConfigString(a, true)
				if err != nil {
					return nil, err
				}
				switch k {
				case "sasl_password", "sasl.password", "password":
					spec.SASLPassword = val
				case "tls_key_pem", "tls.key_pem":
					spec.TLSKeyPEM = val
				default:
					return nil, errPos(ErrSemantic, a.Start, a.End, "unknown SOURCE KAFKA setting %q", a.Name)
				}
				continue
			}
			switch k {
			case "brokers":
				vals, err := evalConfigStringList(a)
				if err != nil {
					return nil, err
				}
				spec.Brokers = vals
			case "topic":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				spec.Topic = v
			case "group_id":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				spec.GroupID = v
			case "format":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				if !isValidEventFormat(v) {
					return nil, errPos(ErrSemantic, a.Start, a.End, "unsupported event format %q", v)
				}
				spec.QueueFormat = strings.ToLower(strings.TrimSpace(v))
			case "start_offset":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				so := strings.ToLower(strings.TrimSpace(v))
				if so != "latest" && so != "earliest" {
					return nil, errPos(ErrSemantic, a.Start, a.End, "start_offset must be 'latest' or 'earliest'")
				}
				spec.StartOffset = so
			case "dlq_topic":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				spec.DLQTopic = v
			case "max_delivery_attempts":
				n, err := evalConfigInt(a)
				if err != nil {
					return nil, err
				}
				if n <= 0 || n > 1000 {
					return nil, errPos(ErrSemantic, a.Start, a.End, "max_delivery_attempts must be in [1..1000]")
				}
				spec.MaxDeliveryAttempts = int(n)
			case "credentials":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				spec.QueueCredentials = v
			case "sasl_mechanism":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				spec.SASLMechanism = v
			case "sasl_username":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				spec.SASLUsername = v
			case "tls_enabled":
				b, err := evalConfigBool(a)
				if err != nil {
					return nil, err
				}
				spec.TLSEnabled = b
			case "tls_ca_file":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				spec.TLSCAFile = v
			case "tls_cert_file":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				spec.TLSCertFile = v
			case "tls_key_file":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				spec.TLSKeyFile = v
			case "tls_insecure_skip_verify":
				b, err := evalConfigBool(a)
				if err != nil {
					return nil, err
				}
				spec.TLSInsecureSkipVerify = b
			default:
				return nil, errPos(ErrSemantic, a.Start, a.End, "unknown SOURCE KAFKA setting %q", a.Name)
			}
		}
		if len(spec.Brokers) == 0 {
			return nil, errAt(ErrSemantic, s, "SOURCE KAFKA requires non-empty brokers")
		}
		if strings.TrimSpace(spec.Topic) == "" {
			return nil, errAt(ErrSemantic, s, "SOURCE KAFKA requires topic")
		}
		if strings.TrimSpace(spec.GroupID) == "" {
			return nil, errAt(ErrSemantic, s, "SOURCE KAFKA requires group_id")
		}

	case "sqs":
		for _, a := range s.QueueArgs {
			k := strings.ToLower(strings.TrimSpace(a.Name))
			if isLakeSecretKey(k) {
				val, err := evalConfigString(a, true)
				if err != nil {
					return nil, err
				}
				switch k {
				case "secret_access_key":
					spec.QueueSecretKey = val
				case "session_token":
					spec.QueueSessionToken = val
				default:
					return nil, errPos(ErrSemantic, a.Start, a.End, "unknown SOURCE SQS setting %q", a.Name)
				}
				continue
			}
			switch k {
			case "queue_url":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				spec.QueueURL = v
			case "region":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				spec.QueueRegion = v
			case "endpoint":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				spec.QueueEndpoint = v
			case "format":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				if !isValidEventFormat(v) {
					return nil, errPos(ErrSemantic, a.Start, a.End, "unsupported event format %q", v)
				}
				spec.QueueFormat = strings.ToLower(strings.TrimSpace(v))
			case "wait_time":
				d, err := evalConfigDuration(a)
				if err != nil {
					return nil, err
				}
				spec.WaitTime = d
			case "visibility_timeout":
				d, err := evalConfigDuration(a)
				if err != nil {
					return nil, err
				}
				spec.VisibilityTimeout = d
			case "heartbeat_interval":
				d, err := evalConfigDuration(a)
				if err != nil {
					return nil, err
				}
				spec.HeartbeatInterval = d
			case "max_lease_duration":
				d, err := evalConfigDuration(a)
				if err != nil {
					return nil, err
				}
				spec.MaxLeaseDuration = d
			case "max_delivery_attempts":
				n, err := evalConfigInt(a)
				if err != nil {
					return nil, err
				}
				if n <= 0 || n > 1000 {
					return nil, errPos(ErrSemantic, a.Start, a.End, "max_delivery_attempts must be in [1..1000]")
				}
				spec.MaxDeliveryAttempts = int(n)
			case "anonymous":
				b, err := evalConfigBool(a)
				if err != nil {
					return nil, err
				}
				spec.QueueAnonymous = b
			case "credentials":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				spec.QueueCredentials = v
			case "access_key_id":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				spec.QueueAccessKeyID = v
			default:
				return nil, errPos(ErrSemantic, a.Start, a.End, "unknown SOURCE SQS setting %q", a.Name)
			}
		}
		if strings.TrimSpace(spec.QueueURL) == "" {
			return nil, errAt(ErrSemantic, s, "SOURCE SQS requires queue_url")
		}
	}

	// 2. READ FROM S3
	if err := checkNoDuplicateKeys(s.SourceArgs, "READ FROM S3"); err != nil {
		return nil, err
	}
	for _, a := range s.SourceArgs {
		k := strings.ToLower(strings.TrimSpace(a.Name))
		if isLakeSecretKey(k) {
			val, err := evalConfigString(a, true)
			if err != nil {
				return nil, err
			}
			switch k {
			case "secret_access_key":
				spec.SourceSecretKey = val
			case "session_token":
				spec.SourceSessionToken = val
			default:
				return nil, errPos(ErrSemantic, a.Start, a.End, "unknown READ FROM S3 setting %q", a.Name)
			}
			continue
		}
		switch k {
		case "bucket":
			v, err := evalConfigString(a, false)
			if err != nil {
				return nil, err
			}
			spec.SourceBucket = v
		case "prefix":
			v, err := evalConfigString(a, false)
			if err != nil {
				return nil, err
			}
			spec.SourcePrefix = v
		case "region":
			v, err := evalConfigString(a, false)
			if err != nil {
				return nil, err
			}
			spec.SourceRegion = v
		case "endpoint":
			v, err := evalConfigString(a, false)
			if err != nil {
				return nil, err
			}
			spec.SourceEndpoint = v
		case "force_path_style":
			b, err := evalConfigBool(a)
			if err != nil {
				return nil, err
			}
			spec.SourceForcePathStyle = b
		case "anonymous":
			b, err := evalConfigBool(a)
			if err != nil {
				return nil, err
			}
			spec.SourceAnonymous = b
		case "credentials":
			v, err := evalConfigString(a, false)
			if err != nil {
				return nil, err
			}
			spec.SourceCredentials = v
		case "access_key_id":
			v, err := evalConfigString(a, false)
			if err != nil {
				return nil, err
			}
			spec.SourceAccessKeyID = v
		default:
			return nil, errPos(ErrSemantic, a.Start, a.End, "unknown READ FROM S3 setting %q", a.Name)
		}
	}
	if strings.TrimSpace(spec.SourceBucket) == "" {
		return nil, errAt(ErrSemantic, s, "READ FROM S3 requires bucket")
	}

	// 3. STORE SIDECARS (LOCAL | S3)
	if err := checkNoDuplicateKeys(s.SidecarStoreArgs, "STORE SIDECARS "+strings.ToUpper(s.SidecarStoreType)); err != nil {
		return nil, err
	}
	switch s.SidecarStoreType {
	case "local":
		for _, a := range s.SidecarStoreArgs {
			k := strings.ToLower(strings.TrimSpace(a.Name))
			if isLakeSecretKey(k) {
				_, err := evalConfigString(a, true)
				return nil, err
			}
			switch k {
			case "dir":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				if strings.HasPrefix(strings.ToLower(strings.TrimSpace(v)), "file://") {
					return nil, errPos(ErrSemantic, a.Start, a.End, "local sidecar dir must be a filesystem path, not a file:// URI")
				}
				spec.LocalDir = v
			default:
				return nil, errPos(ErrSemantic, a.Start, a.End, "unknown STORE SIDECARS LOCAL setting %q", a.Name)
			}
		}

	case "s3":
		for _, a := range s.SidecarStoreArgs {
			k := strings.ToLower(strings.TrimSpace(a.Name))
			if isLakeSecretKey(k) {
				val, err := evalConfigString(a, true)
				if err != nil {
					return nil, err
				}
				switch k {
				case "secret_access_key":
					spec.SidecarSecretKey = val
				case "session_token":
					spec.SidecarSessionToken = val
				default:
					return nil, errPos(ErrSemantic, a.Start, a.End, "unknown STORE SIDECARS S3 setting %q", a.Name)
				}
				continue
			}
			switch k {
			case "bucket":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				spec.SidecarBucket = v
			case "prefix":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				spec.SidecarPrefix = v
			case "region":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				spec.SidecarRegion = v
			case "endpoint":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				spec.SidecarEndpoint = v
			case "force_path_style":
				b, err := evalConfigBool(a)
				if err != nil {
					return nil, err
				}
				spec.SidecarForcePathStyle = b
			case "anonymous":
				b, err := evalConfigBool(a)
				if err != nil {
					return nil, err
				}
				spec.SidecarAnonymous = b
			case "credentials":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				spec.SidecarCredentials = v
			case "access_key_id":
				v, err := evalConfigString(a, false)
				if err != nil {
					return nil, err
				}
				spec.SidecarAccessKeyID = v
			default:
				return nil, errPos(ErrSemantic, a.Start, a.End, "unknown STORE SIDECARS S3 setting %q", a.Name)
			}
		}
		if strings.TrimSpace(spec.SidecarBucket) == "" {
			return nil, errAt(ErrSemantic, s, "STORE SIDECARS S3 requires bucket")
		}
	}

	// 4. SETTINGS (...)
	if err := checkNoDuplicateKeys(s.SettingsArgs, "SETTINGS"); err != nil {
		return nil, err
	}
	settings, err := compileLakeIndexerSettings(s.SettingsArgs, false)
	if err != nil {
		return nil, err
	}
	spec.Settings = settings

	return lakeIndexerResult(lakeIndexerMutationSchema(), &LakeIndexerOp{
		Kind:        LakeIndexerOpCreate,
		Name:        s.Name,
		OrReplace:   s.OrReplace,
		IfNotExists: s.IfNotExists,
		Create:      spec,
	}), nil
}

func compileAlterLakeIndexer(s *ast.AlterLakeIndexerStmt) (*Result, error) {
	if !isValidLakeIdent(s.Name) {
		return nil, errAt(ErrSemantic, s, "invalid lake indexer name %q", s.Name)
	}
	if err := checkNoDuplicateKeys(s.SetArgs, "ALTER LAKE INDEXER SET"); err != nil {
		return nil, err
	}
	settings, err := compileLakeIndexerSettings(s.SetArgs, true)
	if err != nil {
		return nil, err
	}

	return lakeIndexerResult(lakeIndexerMutationSchema(), &LakeIndexerOp{
		Kind:  LakeIndexerOpAlter,
		Name:  s.Name,
		Alter: settings,
	}), nil
}

func compileLakeIndexerSettings(args []ast.NamedArg, allowQueueOverrides bool) ([]LakeIndexerSetting, error) {
	out := make([]LakeIndexerSetting, 0, len(args))
	for _, a := range args {
		k := strings.ToLower(strings.TrimSpace(a.Name))
		k = strings.TrimPrefix(k, "options.")
		if isLakeSecretKey(k) || isLakeSecretKey(strings.TrimPrefix(k, "queue.")) || isLakeSecretKey(strings.TrimPrefix(k, "source.")) {
			_, err := evalConfigString(a, true)
			if err != nil {
				return nil, err
			}
		}

		switch k {
		case "enabled":
			b, err := evalConfigBool(a)
			if err != nil {
				return nil, err
			}
			out = append(out, LakeIndexerSetting{Key: k, Bool: b})
		case "workers":
			n, err := evalConfigInt(a)
			if err != nil {
				return nil, err
			}
			if n <= 0 || n > 1024 {
				return nil, errPos(ErrSemantic, a.Start, a.End, "workers must be in [1..1024]")
			}
			out = append(out, LakeIndexerSetting{Key: k, Int: n})
		case "max_memory":
			bs, err := evalConfigByteSize(a)
			if err != nil {
				return nil, err
			}
			out = append(out, LakeIndexerSetting{Key: k, Int: bs})
		case "max_overhead":
			f, err := evalConfigFloat(a)
			if err != nil {
				return nil, err
			}
			if math.IsNaN(f) || math.IsInf(f, 0) || f <= 0 || f > 1 {
				return nil, errPos(ErrSemantic, a.Start, a.End, "max_overhead must be in (0, 1]")
			}
			out = append(out, LakeIndexerSetting{Key: k, Float: f})
		case "vblock_rows":
			n, err := evalConfigInt(a)
			if err != nil {
				return nil, err
			}
			if n < minLakeVBlockRows || n > maxLakeVBlockRows {
				return nil, errPos(ErrSemantic, a.Start, a.End, "vblock_rows must be in [%d..%d]", minLakeVBlockRows, maxLakeVBlockRows)
			}
			out = append(out, LakeIndexerSetting{Key: k, Int: n})
		case "puffin", "binary_as_string":
			b, err := evalConfigBool(a)
			if err != nil {
				return nil, err
			}
			out = append(out, LakeIndexerSetting{Key: k, Bool: b})
		case "time_fields":
			vals, err := evalConfigStringList(a)
			if err != nil {
				return nil, err
			}
			out = append(out, LakeIndexerSetting{Key: k, Strs: vals})
		case "ack_mode":
			v, err := evalConfigString(a, false)
			if err != nil {
				return nil, err
			}
			vl := strings.ToLower(strings.TrimSpace(v))
			if vl != "manifest" && vl != "sidecar" {
				return nil, errPos(ErrSemantic, a.Start, a.End, "ack_mode must be 'manifest' or 'sidecar'")
			}
			out = append(out, LakeIndexerSetting{Key: k, Str: vl})
		case "manifest_flush_every":
			n, err := evalConfigInt(a)
			if err != nil {
				return nil, err
			}
			if n <= 0 {
				return nil, errPos(ErrSemantic, a.Start, a.End, "manifest_flush_every must be positive")
			}
			out = append(out, LakeIndexerSetting{Key: k, Int: n})
		case "manifest_flush_interval":
			d, err := evalConfigDuration(a)
			if err != nil {
				return nil, err
			}
			out = append(out, LakeIndexerSetting{Key: k, Int: int64(d)})
		case "stale_source_retries":
			n, err := evalConfigInt(a)
			if err != nil {
				return nil, err
			}
			if n < 0 || n > 100 {
				return nil, errPos(ErrSemantic, a.Start, a.End, "stale_source_retries must be in [0..100]")
			}
			out = append(out, LakeIndexerSetting{Key: k, Int: n})
		case "dlq_topic", "queue.dlq_topic", "credentials", "queue.credentials", "source.credentials":
			if !allowQueueOverrides {
				return nil, errPos(ErrSemantic, a.Start, a.End, "setting %q belongs in SOURCE or READ FROM S3, not SETTINGS", a.Name)
			}
			v, err := evalConfigString(a, false)
			if err != nil {
				return nil, err
			}
			out = append(out, LakeIndexerSetting{Key: k, Str: v})
		case "visibility_timeout", "heartbeat_interval", "max_lease_duration", "wait_time":
			if !allowQueueOverrides {
				return nil, errPos(ErrSemantic, a.Start, a.End, "setting %q belongs in SOURCE SQS, not SETTINGS", a.Name)
			}
			d, err := evalConfigDuration(a)
			if err != nil {
				return nil, err
			}
			out = append(out, LakeIndexerSetting{Key: k, Int: int64(d)})
		case "max_delivery_attempts":
			if !allowQueueOverrides {
				return nil, errPos(ErrSemantic, a.Start, a.End, "setting %q belongs in SOURCE, not SETTINGS", a.Name)
			}
			n, err := evalConfigInt(a)
			if err != nil {
				return nil, err
			}
			if n <= 0 || n > 1000 {
				return nil, errPos(ErrSemantic, a.Start, a.End, "max_delivery_attempts must be in [1..1000]")
			}
			out = append(out, LakeIndexerSetting{Key: k, Int: n})
		default:
			return nil, errPos(ErrSemantic, a.Start, a.End, "unknown lake indexer setting %q", a.Name)
		}
	}

	return out, nil
}
