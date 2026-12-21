package store

import (
	"database/sql"
	"errors"
)

// Setting returns the value saved under key, or "" when there is none.
func (t *Tx) Setting(key string) (string, error) {
	row, err := t.queryRowID(stmtSelectSetting, key)
	if err != nil {
		return "", err
	}
	var v string
	err = row.Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return v, err
}

// SetSetting saves value under key; an empty value removes the key.
func (t *Tx) SetSetting(key, value string) error {
	if value == "" {
		_, err := t.execID(stmtDeleteSetting, key)
		return err
	}
	_, err := t.execID(stmtSetSetting, key, value)
	return err
}
