package ast

import "github.com/lynxbase/lynxdb/pkg/sql/lexer"

// CreateLakeIndexerStmt represents:
//
//	CREATE [OR REPLACE] LAKE INDEXER [IF NOT EXISTS] <name>
//	SOURCE (KAFKA | SQS) ( ... )
//	READ FROM S3 ( ... )
//	STORE SIDECARS (LOCAL | S3) [ ( ... ) ]
//	[ SETTINGS ( ... ) ]
type CreateLakeIndexerStmt struct {
	Name             string
	OrReplace        bool
	IfNotExists      bool
	QueueType        string // "kafka" or "sqs"
	QueueArgs        []NamedArg
	SourceArgs       []NamedArg
	SidecarStoreType string // "local" or "s3"
	SidecarStoreArgs []NamedArg
	SettingsArgs     []NamedArg
	Start, End       lexer.Pos
}

func (s *CreateLakeIndexerStmt) Span() (lexer.Pos, lexer.Pos) { return s.Start, s.End }
func (*CreateLakeIndexerStmt) isStatement()                   {}

// AlterLakeIndexerStmt represents ALTER LAKE INDEXER <name> SET key = val [, ...].
type AlterLakeIndexerStmt struct {
	Name       string
	SetArgs    []NamedArg
	Start, End lexer.Pos
}

func (s *AlterLakeIndexerStmt) Span() (lexer.Pos, lexer.Pos) { return s.Start, s.End }
func (*AlterLakeIndexerStmt) isStatement()                   {}

// DropLakeIndexerStmt represents DROP LAKE INDEXER [IF EXISTS] <name>.
type DropLakeIndexerStmt struct {
	Name       string
	IfExists   bool
	Start, End lexer.Pos
}

func (s *DropLakeIndexerStmt) Span() (lexer.Pos, lexer.Pos) { return s.Start, s.End }
func (*DropLakeIndexerStmt) isStatement()                   {}

// SystemLakeIndexerStmt represents SYSTEM (PAUSE | RESUME | FLUSH | BACKFILL) LAKE INDEXER <name>.
type SystemLakeIndexerStmt struct {
	Action     string // "pause", "resume", "flush", "backfill"
	Name       string
	Start, End lexer.Pos
}

func (s *SystemLakeIndexerStmt) Span() (lexer.Pos, lexer.Pos) { return s.Start, s.End }
func (*SystemLakeIndexerStmt) isStatement()                   {}

// ShowLakeIndexersStmt represents SHOW LAKE INDEXERS [LIKE '...'].
type ShowLakeIndexersStmt struct {
	Like       string
	Start, End lexer.Pos
}

func (s *ShowLakeIndexersStmt) Span() (lexer.Pos, lexer.Pos) { return s.Start, s.End }
func (*ShowLakeIndexersStmt) isStatement()                   {}

// ShowCreateLakeIndexerStmt represents SHOW CREATE LAKE INDEXER <name>.
type ShowCreateLakeIndexerStmt struct {
	Name       string
	Start, End lexer.Pos
}

func (s *ShowCreateLakeIndexerStmt) Span() (lexer.Pos, lexer.Pos) { return s.Start, s.End }
func (*ShowCreateLakeIndexerStmt) isStatement()                   {}
