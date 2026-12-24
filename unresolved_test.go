package urdr

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// endedDelivery is a delivery that its reactor is done with once done is set.
type endedDelivery struct {
	Delivery[*wrapperspb.StringValue]
	done, broken bool
	asked        int
}

func (d *endedDelivery) passed(context.Context) (bool, error) {
	d.asked++
	if d.broken {
		return true, errors.New("the Cell is down")
	}
	return d.done, nil
}

func TestUnresolvedSendsAreBoundedAndNotReplaced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var u unresolvedSends
		request := func(id string) func() (proto.Message, error) {
			return func() (proto.Message, error) { return wrapperspb.String(id), nil }
		}
		deliveries := make([]*endedDelivery, maxUnresolved)
		for i := range deliveries {
			id := strconv.Itoa(i)
			deliveries[i] = new(endedDelivery)
			if _, err := u.keep(id, deliveries[i], request("first "+id)); err != nil {
				t.Fatal(err)
			}
		}
		prepared := false
		_, err := u.keep("late", new(endedDelivery), func() (proto.Message, error) { prepared = true; return nil, nil })
		if connect.CodeOf(err) != connect.CodeUnavailable || prepared {
			t.Errorf("a send without room: %v, prepared = %v; want Unavailable before preparing", err, prepared)
		}
		// Neither a full store nor another try changes what was sent.
		for i := range deliveries {
			id := strconv.Itoa(i)
			held, err := u.keep(id, deliveries[i], request("second "+id))
			if err != nil || held.(*wrapperspb.StringValue).GetValue() != "first "+id {
				t.Fatalf("send %s holds %v, %v; want the first request", id, held, err)
			}
		}

		deliveries[3].done, deliveries[5].broken = true, true
		u.expire(t.Context())
		if len(u.byID) != maxUnresolved {
			t.Error("a send that just began was asked about")
		}
		for range maxUnresolved {
			time.Sleep(time.Second)
			u.expire(t.Context())
		}
		if len(u.byID) != maxUnresolved-1 || u.byID["3"] != nil {
			t.Errorf("%d sends are held, want all but the one whose event is done", len(u.byID))
		}
		if _, err := u.keep("late", new(endedDelivery), request("late")); err != nil {
			t.Errorf("a send with room: %v", err)
		}
		u.drop("late")
		if _, err := u.keep("fails", new(endedDelivery), func() (proto.Message, error) { return nil, errors.New("no contract") }); err == nil || u.byID["fails"] != nil {
			t.Errorf("a request that was not prepared is held: %v", err)
		}
	})
}
