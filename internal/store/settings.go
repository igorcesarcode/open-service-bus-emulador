package store

// Setting returns the value saved under key, or "" when there is none.
func (t *Tx) Setting(key string) (string, error) {
	h, err := t.ensureConn()
	if err != nil {
		return "", err
	}
	nv := h.prepNV(1)
	nv[0].Value = key
	found, err := h.queryOneRow(stmtSelectSetting, 1, 1)
	if err != nil || !found {
		return "", err
	}
	v := asString(h.scanVals[0])
	h.clearScanVals(1)
	return v, nil
}

// SetSetting saves value under key; an empty value removes the key.
func (t *Tx) SetSetting(key, value string) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	if value == "" {
		nv := h.prepNV(1)
		nv[0].Value = key
		_, err = t.execPrepared(h, stmtDeleteSetting, 1)
		return err
	}
	nv := h.prepNV(2)
	nv[0].Value = key
	nv[1].Value = value
	_, err = t.execPrepared(h, stmtSetSetting, 2)
	return err
}
