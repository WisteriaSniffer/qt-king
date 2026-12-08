// Package mirror 按源端的实际状态修正副本：表、行都以源端为准，一轮只有一个方向。
// 平时源是 CE、副本是企业版。青藤运行在企业版上的期间可以把方向对调，把企业版的改动写回 CE。
package mirror

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"qt-king/internal/db"
)

// Kind 决定一个列怎么读、怎么算摘要、怎么写回。
type Kind int

const (
	Number  Kind = iota // 整数和定点数：文本就是准确值
	Float               // 单精度：文本只有 6 位有效数字，必须先转成双精度
	Double              // 双精度
	Time                // 日期和时间
	Text                // 字符、枚举、集合
	Bytes               // binary、varbinary、bit
	TextLOB             // text 一族和 json
	BlobLOB             // blob 一族
)

var kinds = map[string]Kind{
	"tinyint": Number, "smallint": Number, "mediumint": Number, "int": Number, "integer": Number, "bigint": Number,
	"decimal": Number, "numeric": Number, "year": Number,
	"float": Float, "double": Double, "real": Double,
	"date": Time, "datetime": Time, "timestamp": Time, "time": Time,
	"char": Text, "varchar": Text, "enum": Text, "set": Text,
	"bit": Bytes, "binary": Bytes, "varbinary": Bytes,
	"tinytext": TextLOB, "text": TextLOB, "mediumtext": TextLOB, "longtext": TextLOB, "json": TextLOB,
	"tinyblob": BlobLOB, "blob": BlobLOB, "mediumblob": BlobLOB, "longblob": BlobLOB,
}

// KindOf 返回数据类型的处理方式。不认识的类型（例如空间类型）返回 false，这样的表不同步。
func KindOf(dataType string) (Kind, bool) {
	k, ok := kinds[strings.ToLower(dataType)]
	return k, ok
}

// Column 是表里的一列。
type Column struct {
	Name string
	Type string // DATA_TYPE
	Kind Kind
}

// Table 是一张要同步的表。只支持单列主键，主键不能是近似数值或大对象。
type Table struct {
	Schema  string
	Name    string
	Columns []Column
	Key     int // 主键列在 Columns 里的位置
	// 估算值，只用来决定每块放多少行。
	Rows  int64
	Bytes int64
}

// FQN 是带库名的表名。
func (t *Table) FQN() string { return db.Ident(t.Schema) + "." + db.Ident(t.Name) }

// ID 是状态文件和日志里使用的名字。
func (t *Table) ID() string { return t.Schema + "." + t.Name }

func (t *Table) key() Column { return t.Columns[t.Key] }

func (t *Table) hasLOB() bool {
	for _, c := range t.Columns {
		if c.Kind == TextLOB || c.Kind == BlobLOB {
			return true
		}
	}
	return false
}

// Range 是主键上的一段：大于 Lo，不大于 Hi。空指针表示这一侧没有边界。
type Range struct {
	Lo *string
	Hi *string
}

var (
	plainNumber = regexp.MustCompile(`^-?[0-9]+(\.[0-9]+)?$`)
	floatNumber = regexp.MustCompile(`^-?([0-9]+\.?[0-9]*|\.[0-9]+)([eE][-+]?[0-9]+)?$`)
	escapeByte  = [256]byte{'\\': '\\', '\'': '\'', 0: '0', '\n': 'n', '\r': 'r', 0x1a: 'Z'}
)

// Literal 把从数据库读到的文本写成 SQL 字面量。会话的 sql_mode 由程序设定，反斜杠转义有效。
func Literal(kind Kind, raw []byte) string {
	var b strings.Builder
	b.Grow(literalCapacity(kind, raw))
	appendLiteral(&b, kind, raw)
	return b.String()
}

// 预留转义后的长度。有效数值少用两处引号，其余字面量正好填满。
func literalCapacity(kind Kind, raw []byte) int {
	if raw == nil {
		return 4
	}
	if kind == Bytes {
		return 3 + 2*len(raw)
	}
	n := len(raw) + 2
	if kind == BlobLOB {
		n += len("_binary")
	}
	for _, v := range raw {
		if escapeByte[v] != 0 {
			n++
		}
	}
	return n
}

func appendLiteral(b *strings.Builder, kind Kind, raw []byte) {
	if raw == nil {
		b.WriteString("NULL")
		return
	}
	switch kind {
	case Number:
		if plainNumber.Match(raw) {
			b.Write(raw)
			return
		}
	case Float, Double:
		if floatNumber.Match(raw) {
			b.Write(raw)
			return
		}
	case Bytes:
		const digits = "0123456789abcdef"
		b.WriteString("x'")
		for _, v := range raw {
			b.WriteByte(digits[v>>4])
			b.WriteByte(digits[v&15])
		}
		b.WriteByte('\'')
		return
	case BlobLOB:
		b.WriteString("_binary")
	}
	b.WriteByte('\'')
	start := 0
	for i, v := range raw {
		if escaped := escapeByte[v]; escaped != 0 {
			b.Write(raw[start:i])
			b.WriteByte('\\')
			b.WriteByte(escaped)
			start = i + 1
		}
	}
	b.Write(raw[start:])
	b.WriteByte('\'')
}

func (t *Table) keyLiteral(key string) string { return Literal(t.key().Kind, []byte(key)) }

// Where 是一段主键范围对应的条件，没有边界时返回空串。
func (t *Table) Where(r Range) string {
	if r.Lo == nil && r.Hi == nil {
		return ""
	}
	var parts []string
	name := db.Ident(t.key().Name)
	if r.Lo != nil {
		parts = append(parts, name+" > "+t.keyLiteral(*r.Lo))
	}
	if r.Hi != nil {
		parts = append(parts, name+" <= "+t.keyLiteral(*r.Hi))
	}
	return " WHERE " + strings.Join(parts, " AND ")
}

func (t *Table) keysIn(keys []string) string {
	lits := make([]string, len(keys))
	for i, k := range keys {
		lits[i] = t.keyLiteral(k)
	}
	return " WHERE " + db.Ident(t.key().Name) + " IN (" + strings.Join(lits, ", ") + ")"
}

// from 是 FROM 子句。snapshot 不为零时读取 CE 在那个时点的数据。
func (t *Table) from(snapshot int64) string {
	if snapshot == 0 {
		return " FROM " + t.FQN()
	}
	return " FROM " + t.FQN() + " AS OF SNAPSHOT " + strconv.FormatInt(snapshot, 10)
}

// ORA_ROWSCN refers to the base row. Older CE releases can return error 4016
// when a secondary index supplies the rows, and do not support historical reads
// of this pseudocolumn.
func (t *Table) versionFrom() string { return t.from(0) + " FORCE INDEX (PRIMARY)" }

func selectExpr(c Column) string {
	if c.Kind == Float {
		return "CAST(" + db.Ident(c.Name) + " AS DOUBLE)"
	}
	return db.Ident(c.Name)
}

// SelectList 是复制行时的列清单，顺序与 Columns 一致。
func (t *Table) SelectList() string {
	exprs := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		exprs[i] = selectExpr(c)
	}
	return strings.Join(exprs, ", ")
}

// digestField 把一列变成只含 ASCII 的文本：数值和时间原样，字符和二进制取十六进制，
// 大对象在精确比对时取长度加 MD5、在轻量比对时只取长度。空值记为 N，三者的字母表互不重叠。
func digestField(c Column, exact bool) string {
	name := db.Ident(c.Name)
	var expr string
	switch c.Kind {
	case Number, Double, Time:
		expr = name
	case Float:
		expr = "CAST(" + name + " AS DOUBLE)"
	case TextLOB, BlobLOB:
		expr = "LENGTH(" + name + ")"
		if exact {
			expr = "CONCAT(LENGTH(" + name + "), ':', MD5(" + name + "))"
		}
	default:
		expr = "HEX(" + name + ")"
	}
	return "IFNULL(" + expr + ", 'N')"
}

// RowText 是一行的规范文本，两端必须用同一个表达式。
func (t *Table) RowText(exact bool) string {
	fields := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		fields[i] = digestField(c, exact)
	}
	return "CONCAT_WS(',', " + strings.Join(fields, ", ") + ")"
}

const sliceSum = "IFNULL(SUM(CAST(CONV(SUBSTRING(d, %d, 8), 16, 10) AS UNSIGNED)), 0)"

// DigestSQL 在库内算出一段范围的行数和摘要，只返回一行。
// 轻量：行数和各行 CRC32 之和。精确：再加上各行 MD5 分成四段各自求和，与行的顺序无关。
func (t *Table) DigestSQL(r Range, snapshot int64, exact bool) string {
	if !exact {
		return "SELECT COUNT(*), IFNULL(SUM(CRC32(" + t.RowText(false) + ")), 0)" + t.from(snapshot) + t.Where(r)
	}
	return t.exactDigestSQL(r, snapshot, false)
}

// A version observation reads the digest and row versions from the same SQL snapshot.
func (t *Table) exactDigestSQL(r Range, snapshot int64, versions bool) string {
	sums := make([]string, 4)
	for i := range sums {
		sums[i] = fmt.Sprintf(sliceSum, i*8+1)
	}
	from := t.from(snapshot)
	var projected, aggregated string
	if versions {
		projected, aggregated = ", ORA_ROWSCN AS row_version", ", COUNT(row_version), MAX(row_version)"
		from = t.versionFrom()
	}
	return "SELECT COUNT(*), IFNULL(SUM(c), 0), " + strings.Join(sums, ", ") + aggregated + " FROM (SELECT CRC32(" + t.RowText(false) +
		") AS c, MD5(" + t.RowText(true) + ") AS d" + projected + from + t.Where(r) + ") x"
}

// RowDigestSQL 返回指定主键的精确摘要。省略 keys 时读取给定范围。
func (t *Table) RowDigestSQL(r Range, snapshot int64, keys ...string) string {
	where := t.Where(r)
	if len(keys) > 0 {
		where = t.keysIn(keys)
	}
	return "SELECT " + db.Ident(t.key().Name) + ", MD5(" + t.RowText(true) + ")" + t.from(snapshot) + where
}

// SplitSQL 返回 lo 之后第 n 行的主键，用作下一个块的上界。
func (t *Table) SplitSQL(r Range, snapshot int64, n int) string {
	name := db.Ident(t.key().Name)
	return "SELECT " + name + t.from(snapshot) + t.Where(r) + " ORDER BY " + name + fmt.Sprintf(" LIMIT 1 OFFSET %d", n-1)
}

// RowsSQL 读取一段范围或一组主键的完整行。
func (t *Table) RowsSQL(r Range, keys []string, snapshot int64) string {
	where := t.Where(r)
	if keys != nil {
		where = t.keysIn(keys)
	}
	return "SELECT " + t.SelectList() + t.from(snapshot) + where
}

// InsertPrefix 是插入语句里 VALUES 之前的部分。
func (t *Table) InsertPrefix() string {
	names := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		names[i] = db.Ident(c.Name)
	}
	return "INSERT INTO " + t.FQN() + " (" + strings.Join(names, ", ") + ") VALUES "
}

// ValuesTuple 把一行写成 (v1, v2, ...)。
func (t *Table) ValuesTuple(row [][]byte) string {
	var b strings.Builder
	b.Grow(t.tupleCapacity(row))
	t.appendTuple(&b, row)
	return b.String()
}

func (t *Table) tupleCapacity(row [][]byte) int {
	n := 2 + 2*max(0, len(t.Columns)-1)
	for i, c := range t.Columns {
		n += literalCapacity(c.Kind, row[i])
	}
	return n
}

func (t *Table) appendTuple(b *strings.Builder, row [][]byte) {
	b.WriteByte('(')
	for i, c := range t.Columns {
		if i > 0 {
			b.WriteString(", ")
		}
		appendLiteral(b, c.Kind, row[i])
	}
	b.WriteByte(')')
}

// DeleteSQL 删除一组主键对应的行。
func (t *Table) DeleteSQL(keys []string) string { return "DELETE FROM " + t.FQN() + t.keysIn(keys) }

// DeleteRangeSQL 删除一段范围内的全部行。
func (t *Table) DeleteRangeSQL(r Range) string { return "DELETE FROM " + t.FQN() + t.Where(r) }

// QualifyCreate 给 SHOW CREATE TABLE 的结果加上库名，这样执行时不需要先切换当前库。
func QualifyCreate(schema, table, ddl string) (string, error) {
	prefix := "CREATE TABLE " + db.Ident(table) + " "
	if !strings.HasPrefix(ddl, prefix) {
		return "", fmt.Errorf("%s.%s 的建表语句不是预期的形式", schema, table)
	}
	return "CREATE TABLE " + db.Ident(schema) + "." + db.Ident(table) + " " + ddl[len(prefix):], nil
}

// 换一个版本执行建表语句时保留下来的表选项：字符集、排序规则、注释和自增设置。
var portableOptions = map[string]bool{"AUTO_INCREMENT": true, "AUTO_INCREMENT_MODE": true, "COMMENT": true,
	"DEFAULT CHARSET": true, "CHARSET": true, "DEFAULT CHARACTER SET": true, "CHARACTER SET": true, "DEFAULT COLLATE": true, "COLLATE": true}

func optionName(name string) bool {
	if name == "" {
		return false
	}
	for i, r := range name {
		if !(r >= 'A' && r <= 'Z') && r != '_' && !(r == ' ' && i > 0 && name[i-1] != ' ') {
			return false
		}
	}
	return name[len(name)-1] != ' '
}

// PortableCreate 把一端输出的建表语句改写成另一个版本也能执行的形式。列和索引原样保留；
// 表选项只留下字符集、排序规则、注释和自增设置，副本数、压缩、块大小这类与存储有关的选项去掉，
// 由目标端用自己的默认值。企业版比 CE 新，它输出的存储选项 CE 不一定认识。
// 表选项里有认不出来的写法（例如分区子句）时报错，不猜。
func PortableCreate(ddl string) (string, error) {
	end := strings.LastIndex(ddl, "\n)")
	if !strings.HasPrefix(ddl, "CREATE TABLE ") || end < 0 {
		return "", errors.New("建表语句不是预期的形式")
	}
	body, tail := ddl[:end+2], ddl[end+2:]
	var kept []string
	for i := 0; ; {
		for i < len(tail) && (tail[i] == ' ' || tail[i] == '\n' || tail[i] == '\t') {
			i++
		}
		if i == len(tail) {
			break
		}
		eq := strings.IndexByte(tail[i:], '=')
		if eq < 0 {
			return "", fmt.Errorf("表选项里有认不出来的写法：%.40s", tail[i:])
		}
		name := strings.TrimSpace(tail[i : i+eq])
		if !optionName(name) {
			return "", fmt.Errorf("表选项里有认不出来的写法：%.40s", tail[i:])
		}
		i += eq + 1
		for i < len(tail) && tail[i] == ' ' {
			i++
		}
		start := i
		if i < len(tail) && tail[i] == '\'' {
			for i++; ; i++ {
				switch {
				case i >= len(tail):
					return "", fmt.Errorf("表选项 %s 的值没有结束", name)
				case tail[i] == '\\':
					i++
					continue
				case tail[i] == '\'' && i+1 < len(tail) && tail[i+1] == '\'':
					i++
					continue
				}
				if tail[i] == '\'' {
					i++
					break
				}
			}
		} else {
			for i < len(tail) && tail[i] != ' ' && tail[i] != '\n' {
				i++
			}
		}
		if start == i {
			return "", fmt.Errorf("表选项 %s 没有值", name)
		}
		if portableOptions[name] {
			kept = append(kept, name+" = "+tail[start:i])
		}
	}
	if len(kept) == 0 {
		return body, nil
	}
	return body + " " + strings.Join(kept, " "), nil
}
