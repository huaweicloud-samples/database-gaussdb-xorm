package gaussdbxorm

import (
	"database/sql/driver"
	"fmt"
	"strings"
	"time"
)

// OracleDate preserves the time component of an O-mode DATE. SQL writes should
// use TO_DATE(?, 'YYYY-MM-DD HH24:MI:SS') with Parameter(), avoiding session NLS.
type OracleDate struct {
	Time  time.Time
	Valid bool
}

func (d *OracleDate) Scan(src any) error {
	if src == nil {
		*d = OracleDate{}
		return nil
	}
	if t, ok := src.(time.Time); ok {
		*d = OracleDate{t, true}
		return nil
	}
	var s string
	switch v := src.(type) {
	case string:
		s = v
	case []byte:
		s = string(v)
	default:
		return fmt.Errorf("unsupported Oracle DATE value %T", src)
	}
	if strings.HasSuffix(s, " BC") {
		return fmt.Errorf("BC Oracle DATE requires an explicit application representation")
	}
	s = strings.TrimSuffix(s, " AD")
	for _, layout := range []string{"2006-01-02 15:04:05.999999999", "2006-01-02"} {
		if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			*d = OracleDate{t, true}
			return nil
		}
	}
	return fmt.Errorf("invalid Oracle DATE representation")
}
func (d OracleDate) Parameter() driver.Value {
	if !d.Valid {
		return nil
	}
	return d.Time.Format("2006-01-02 15:04:05")
}

// Value keeps writes on the explicit TO_DATE path. For reads XORM must use
// Scan directly because a DATE mapped to TIMESTAMP can arrive as time.Time.
// Implementing XORM's byte-only Conversion interface would take precedence.
func (d OracleDate) Value() (driver.Value, error) {
	_, err := d.ToDB()
	return nil, err
}

// ToDB prevents DATE writes from silently depending on session NLS settings.
// Omit this column from Insert and write it with a bound TO_DATE expression.
func (d *OracleDate) ToDB() ([]byte, error) {
	if !d.Valid {
		return nil, nil
	}
	return nil, fmt.Errorf("write OracleDate using TO_DATE and Parameter, omitting the field from automatic Insert")
}
