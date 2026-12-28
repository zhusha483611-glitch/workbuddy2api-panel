package livecfg

import "errors"

// Behavior is restart-only. Compile it once, never share the mutable allow slice with a request.
type Behavior struct {
	Mode  string   `json:"mode"`
	Allow []string `json:"allow"`
}

type Policy uint16

const (
	Prompt Policy = 1 << iota
	History
	Thinking
	Budget
	Narration
	ToolOnly
	Length
	Browser
	Starved
	Markup
	HostedSearch
	HostedImage
)

var grants = map[string]Policy{
	"prompt": Prompt, "history": History, "thinking": Thinking, "budget": Budget,
	"narration": Narration, "toolonly": ToolOnly, "length": Length, "browser": Browser,
	"starved": Starved, "markup": Markup, "hosted_search": HostedSearch, "hosted_image": HostedImage,
}

func (b Behavior) Compile() (Policy, error) {
	if b.Mode != "native" && b.Mode != "enhanced" && b.Mode != "" {
		return 0, errors.New("behavior.mode: expected native or enhanced")
	}
	var p Policy
	for _, name := range b.Allow {
		grant, ok := grants[name]
		if !ok {
			return 0, errors.New("behavior.allow: unknown capability")
		}
		p |= grant
	}
	if b.Mode != "enhanced" {
		return 0, nil
	}
	return p, nil
}

func (p Policy) Allows(grant Policy) bool { return grant != 0 && p&grant == grant }

// EffectiveAllow returns the active grants in configuration order for the panel.
func (b Behavior) EffectiveAllow(s Snapshot) ([]string, error) {
	p, err := b.Compile()
	if err != nil {
		return nil, err
	}
	p = p.Effective(s)
	active := []string{}
	for _, name := range b.Allow {
		if p.Allows(grants[name]) {
			active = append(active, name)
			p &^= grants[name]
		}
	}
	return active, nil
}

func (p Policy) Effective(s Snapshot) Policy {
	if s.NarrationOff {
		p &^= Narration
	}
	if s.ToolOnlyOff {
		p &^= ToolOnly
	}
	if s.WebSearchOff {
		p &^= HostedSearch
	}
	return p
}
