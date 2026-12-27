package foundationdb

import (
	"context"
	"crypto/rand"
	"testing"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/celltest"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
)

// packetCell commits each decision in one transaction with that of another
// client.
type packetCell struct{ direct }

// direct commits without a packet.
type direct struct {
	urdr.Cell
	g *gateway
}

func (d direct) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	return d.g.CommitDecision(ctx, r)
}

func (c packetCell) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	other := v.CommitDecisionRequest_builder{StreamType: r.GetStreamType(), StreamId: "neighbor-" + rand.Text(), Command: r.GetCommand(), CommandId: rand.Text(), Emission: r.GetEmission()}.Build()
	out, errs := c.g.commitPacket(ctx, []*v.CommitDecisionRequest{other, r})
	if errs[0] != nil {
		return nil, errs[0]
	}
	return out[1], errs[1]
}

func TestNoDecisionOnAStreamThatHasGone(t *testing.T) {
	fdbtest.RequireClusters(t)
	for name, cell := range map[string]func(direct) urdr.Cell{
		"alone":     func(c direct) urdr.Cell { return c },
		"in_packet": func(c direct) urdr.Cell { return packetCell{c} },
	} {
		t.Run(name, func(t *testing.T) {
			domain := rand.Text()
			connect := func(t *testing.T) *gateway {
				g, err := openGateway("/tmp/4500.cluster", domain, domain, 8)
				if err != nil {
					t.Fatal(err)
				}
				return g
			}
			celltest.RunDeletedReads(t, func(t *testing.T) celltest.InterruptedCell {
				return celltest.InterruptedCell{Cell: connect(t).client(), Interrupt: func(t *testing.T, commit func(urdr.Cell) error, meanwhile func()) error {
					g := connect(t)
					db := &rival{Transactor: g.db, action: func(attempt int) error {
						if attempt == 1 {
							meanwhile()
						}
						return nil
					}}
					g.db = db
					err := commit(cell(direct{g.client(), g}))
					if db.attempts < 2 {
						t.Errorf("the command took %d attempts, want a conflict", db.attempts)
					}
					return err
				}}
			})
		})
	}
}
