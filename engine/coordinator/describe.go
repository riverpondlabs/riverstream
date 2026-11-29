package coordinator

import (
	"context"
	stderrors "errors"
	"time"

	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
)

// MemberDescription describes a member of a group, as a description of the
// group lists it.
type MemberDescription struct {
	MemberID   string
	InstanceID string
	ClientID   string
	ClientHost string
	// Metadata is the member's data for the group's protocol, and
	// Assignment what the leader gave it. Both are given only while the
	// group is Stable: in a round, the subscriptions are being gathered
	// and no assignment is settled.
	Metadata   []byte
	Assignment []byte
}

// GroupDescription describes a consumer group.
type GroupDescription struct {
	// Group is the group's name.
	Group string
	// State is the group's state, or Dead for a group that does not exist.
	State        groupState
	ProtocolType string
	ProtocolName string
	// Members are the group's members, in order of id.
	Members []MemberDescription
}

// Describe describes each group named, in the order named. A group that does
// not exist is described as Dead.
func (c *Coordinator) Describe(ctx context.Context, names []string) []GroupDescription {
	descriptions := make([]GroupDescription, len(names))
	for i, name := range names {
		g, err := c.load(ctx, name, false)
		if err != nil {
			descriptions[i] = GroupDescription{Group: name, State: Dead}
			if !stderrors.Is(err, errors.UnknownGroup) {
				c.log.Warn("could not read a consumer group to describe it", "group", name, "err", err)
			}
			continue
		}
		g.mu.Lock()
		c.look(ctx, g, time.Now())
		descriptions[i] = g.describe()
		g.mu.Unlock()
	}
	return descriptions
}

// describe is the group's description. It is called with the group locked.
func (g *group) describe() GroupDescription {
	d := GroupDescription{
		Group:        g.name,
		State:        g.st.State,
		ProtocolType: g.st.ProtocolType,
		ProtocolName: g.st.ProtocolName,
	}
	for _, m := range g.st.Members {
		md := MemberDescription{MemberID: m.ID, InstanceID: m.InstanceID, ClientID: m.ClientID, ClientHost: m.ClientHost}
		if g.st.State == Stable {
			for _, p := range m.Protocols {
				if p.Name == g.st.ProtocolName {
					md.Metadata, md.Assignment = p.Metadata, m.Assignment
					break
				}
			}
		}
		d.Members = append(d.Members, md)
	}
	return d
}

// List returns every group, or only those in the states named, as the
// backend lists them.
func (c *Coordinator) List(ctx context.Context, states []string) ([]store.GroupSummary, error) {
	groups, err := c.groups.ListGroups(ctx)
	if err != nil || len(states) == 0 {
		return groups, err
	}
	wanted := make(map[string]struct{}, len(states))
	for _, state := range states {
		wanted[state] = struct{}{}
	}
	var out []store.GroupSummary
	for _, g := range groups {
		if _, ok := wanted[g.State]; ok {
			out = append(out, g)
		}
	}
	return out, nil
}

// DeleteResult is the answer for one group asked to be deleted.
type DeleteResult struct {
	Group string
	// Err is why the group was not deleted.
	Err error
}

// Delete deletes each group named that has no members. A group that still
// has members is not deleted, and says so with errors.GroupNotEmpty.
func (c *Coordinator) Delete(ctx context.Context, names []string) []DeleteResult {
	results := make([]DeleteResult, len(names))
	for i, name := range names {
		results[i] = c.delete(ctx, name)
	}
	return results
}

func (c *Coordinator) delete(ctx context.Context, name string) DeleteResult {
	g, err := c.load(ctx, name, false)
	if err != nil {
		return DeleteResult{Group: name, Err: err}
	}
	g.mu.Lock()
	c.look(ctx, g, time.Now())
	if g.st.State != Empty {
		g.mu.Unlock()
		return DeleteResult{Group: name, Err: errors.New(errors.GroupNotEmpty, "consumer group %q is %s with %d members", name, g.st.State, len(g.st.Members))}
	}
	err = c.groups.DeleteGroup(ctx, name)
	g.mu.Unlock()
	if err != nil {
		return DeleteResult{Group: name, Err: err}
	}
	c.evict(g)
	return DeleteResult{Group: name}
}
