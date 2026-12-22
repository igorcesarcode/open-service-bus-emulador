package store

import (
	"database/sql/driver"
	"io"
)

// GeoAlias is a Geo-DR alias row.
type GeoAlias struct {
	Alias, Primary, Secondary string
	Paired                    bool
}

// GeoAliases returns the Geo-DR aliases.
func (t *Tx) GeoAliases() ([]GeoAlias, error) {
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	var out []GeoAlias
	err = h.queryRaw(stmtSelectGeoAliases, 0, func(rows driver.Rows) error {
		vals := h.prepScanVals(4)
		defer h.clearScanVals(4)
		for {
			if err := rows.Next(vals); err == io.EOF {
				return nil
			} else if err != nil {
				return err
			}
			out = append(out, GeoAlias{
				Alias:     asString(vals[0]),
				Primary:   asString(vals[1]),
				Secondary: asString(vals[2]),
				Paired:    asInt64(vals[3]) != 0,
			})
		}
	})
	return out, err
}

// SaveGeoAlias inserts or replaces an alias.
func (t *Tx) SaveGeoAlias(a GeoAlias) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	var paired int64
	if a.Paired {
		paired = 1
	}
	nv := h.prepNV(4)
	nv[0].Value = a.Alias
	nv[1].Value = a.Primary
	nv[2].Value = a.Secondary
	nv[3].Value = paired
	_, err = t.execPrepared(h, stmtSaveGeoAlias, 4)
	return err
}

// DeleteGeoAlias removes an alias.
func (t *Tx) DeleteGeoAlias(alias string) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(1)
	nv[0].Value = alias
	_, err = t.execPrepared(h, stmtDeleteGeoAlias, 1)
	return err
}
