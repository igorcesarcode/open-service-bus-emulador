package store

import (
	"database/sql/driver"
	"io"
)

// Policy is a shared access policy row.
type Policy struct {
	Scope, Name              string
	Rights                   int
	PrimaryKey, SecondaryKey string
}

// Policies returns every shared access policy.
func (t *Tx) Policies() ([]Policy, error) {
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	var out []Policy
	err = h.queryRaw(stmtSelectPolicies, 0, func(rows driver.Rows) error {
		vals := h.prepScanVals(5)
		defer h.clearScanVals(5)
		for {
			if err := rows.Next(vals); err == io.EOF {
				return nil
			} else if err != nil {
				return err
			}
			out = append(out, Policy{
				Scope:        asString(vals[0]),
				Name:         asString(vals[1]),
				Rights:       int(asInt64(vals[2])),
				PrimaryKey:   asString(vals[3]),
				SecondaryKey: asString(vals[4]),
			})
		}
	})
	return out, err
}

// SavePolicy inserts or replaces a policy.
func (t *Tx) SavePolicy(p Policy) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(5)
	nv[0].Value = p.Scope
	nv[1].Value = p.Name
	nv[2].Value = int64(p.Rights)
	nv[3].Value = p.PrimaryKey
	nv[4].Value = p.SecondaryKey
	_, err = t.execPrepared(h, stmtSavePolicy, 5)
	return err
}

// DeletePolicy removes a policy.
func (t *Tx) DeletePolicy(scope, name string) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(2)
	nv[0].Value = scope
	nv[1].Value = name
	_, err = t.execPrepared(h, stmtDeletePolicy, 2)
	return err
}

// Assignment is a role assignment row.
type Assignment struct {
	ID                     int64
	Principal, Role, Scope string
}

// Assignments returns every role assignment.
func (t *Tx) Assignments() ([]Assignment, error) {
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	var out []Assignment
	err = h.queryRaw(stmtSelectAssignments, 0, func(rows driver.Rows) error {
		vals := h.prepScanVals(4)
		defer h.clearScanVals(4)
		for {
			if err := rows.Next(vals); err == io.EOF {
				return nil
			} else if err != nil {
				return err
			}
			out = append(out, Assignment{
				ID:        asInt64(vals[0]),
				Principal: asString(vals[1]),
				Role:      asString(vals[2]),
				Scope:     asString(vals[3]),
			})
		}
	})
	return out, err
}

// AddAssignment inserts an assignment unless it exists.
func (t *Tx) AddAssignment(a Assignment) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(3)
	nv[0].Value = a.Principal
	nv[1].Value = a.Role
	nv[2].Value = a.Scope
	_, err = t.execPrepared(h, stmtAddAssignment, 3)
	return err
}

// DeleteAssignment removes an assignment by id.
func (t *Tx) DeleteAssignment(id int64) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(1)
	nv[0].Value = id
	_, err = t.execPrepared(h, stmtDeleteAssignment, 1)
	return err
}
