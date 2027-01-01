package main

import (
	"blustone-queue/internal/queue"
	"bytes"
	"encoding/json"
	"regexp"
)

// Contracts are optional, deployment-defined allowlists. The broker does not
// interpret the business meaning of an action or resolve account references.
type Subscription struct {
	Queue string   `json:"queue"`
	Type  string   `json:"type,omitempty"`
	Drop  []string `json:"drop,omitempty"`
}
type Contract struct {
	Subscribers    []Subscription    `json:"subscribers,omitempty"`
	RequireExpiry  bool              `json:"require_expiry,omitempty"`
	CompletionOnly bool              `json:"completion_only,omitempty"`
	Recurring      bool              `json:"recurring"`
	AllowTTL       bool              `json:"allow_ttl"`
	Required       map[string]string `json:"required"`
	Optional       map[string]string `json:"optional,omitempty"`
	patterns       map[string]*regexp.Regexp
}

func (p *Contract) compile() error {
	if len(p.Required) == 0 || (p.RequireExpiry && (!p.AllowTTL || p.Recurring || p.CompletionOnly)) {
		return queue.Invalid
	}
	p.patterns = make(map[string]*regexp.Regexp)
	for _, fields := range []map[string]string{p.Required, p.Optional} {
		for name, pattern := range fields {
			if !queue.Name.MatchString(name) || p.patterns[name] != nil || pattern == "" {
				return queue.Invalid
			}
			re, e := regexp.Compile("^(?:" + pattern + ")$")
			if e != nil {
				return queue.Invalid
			}
			p.patterns[name] = re
		}
	}
	seen := map[string]bool{}
	for i, s := range p.Subscribers {
		if p.Recurring || p.AllowTTL || p.CompletionOnly || seen[s.Queue] || !queue.Name.MatchString(s.Queue) || i == 0 && s.Type != "" {
			return queue.Invalid
		}
		seen[s.Queue] = true
		for _, k := range s.Drop {
			if p.patterns[k] == nil {
				return queue.Invalid
			}
		}
	}
	return nil
}

func (p Contract) route(contracts map[string]Contract, r *queue.Request) error {
	for _, s := range p.Subscribers {
		var fields map[string]string
		if json.Unmarshal(r.Payload, &fields) != nil {
			return queue.Invalid
		}
		if s.Type != "" && s.Type != fields["type"] {
			continue
		}
		for _, k := range s.Drop {
			delete(fields, k)
		}
		raw, _ := json.Marshal(fields)
		if !contracts[s.Queue].accepts(queue.Request{Payload: raw}) {
			return queue.Invalid
		}
		r.Destinations = append(r.Destinations, queue.Destination{Queue: s.Queue, Payload: raw})
	}
	return nil
}

func (p Contract) accepts(r queue.Request) bool {
	if p.RequireExpiry && r.ExpiresAt == nil {
		return false
	}
	if p.CompletionOnly || (r.ExpiresAt != nil && !p.AllowTTL) || (!p.Recurring && r.Every != 0) || (!p.AllowTTL && r.TTL != 0) {
		return false
	}
	// Tokenize to reject duplicate fields and non-string values, including null.
	d := json.NewDecoder(bytes.NewReader(r.Payload))
	if start, e := d.Token(); e != nil || start != json.Delim('{') {
		return false
	}
	seen := map[string]bool{}
	for d.More() {
		k, e := d.Token()
		name, ok := k.(string)
		if e != nil || !ok || seen[name] || p.patterns[name] == nil {
			return false
		}
		v, e := d.Token()
		value, ok := v.(string)
		if e != nil || !ok || !p.patterns[name].MatchString(value) {
			return false
		}
		seen[name] = true
	}
	if end, e := d.Token(); e != nil || end != json.Delim('}') {
		return false
	}
	for name := range p.Required {
		if !seen[name] {
			return false
		}
	}
	return true
}
