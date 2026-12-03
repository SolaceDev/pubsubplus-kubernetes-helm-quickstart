package main

import (
	"context"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Spec §5.6: direct reply-to; tx.select/commit/rollback.
func rpcTxScenarios() []Scenario {
	return []Scenario{
		{ID: "rpc.direct-reply-to", Name: "request/reply over amq.rabbitmq.reply-to", Run: rpcDirectReplyTo},
		{ID: "tx.commit", Name: "transactional publishes appear only on commit", Run: txCommit},
		{ID: "tx.rollback", Name: "rolled-back publishes never appear", Run: txRollback},
		{ID: "tx.ack-rollback", Name: "a rolled-back ack leaves the message unacked", Run: txAckRollback},
	}
}

const replyTo = "amq.rabbitmq.reply-to"

func rpcDirectReplyTo(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, err := dial(ctx, t.AMQPURL)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()

	// Server side: its own channel, replying to whatever ReplyTo says.
	sch, err := conn.Channel()
	if err != nil {
		return fail(t, "channel", err)
	}
	reqQ := name(t, "rpc-req")
	if err := declareQueue(sch, c, reqQ, nil); err != nil {
		return fail(t, "queue.declare", err)
	}
	reqs, err := sch.Consume(reqQ, "", true, false, false, false, nil)
	if err != nil {
		return fail(t, "server.consume", err)
	}
	seenReplyTo := make(chan string, 1)
	go func() {
		for d := range reqs {
			prefix := "other"
			if strings.HasPrefix(d.ReplyTo, replyTo+".") {
				prefix = replyTo + ".*"
			}
			select {
			case seenReplyTo <- prefix:
			default:
			}
			_ = sch.PublishWithContext(ctx, "", d.ReplyTo, false, false, amqp.Publishing{
				CorrelationId: d.CorrelationId, Body: append([]byte("pong:"), d.Body...)})
		}
	}()

	// Client side: consume from the pseudo-queue (no-ack) before publishing.
	cch, err := conn.Channel()
	if err != nil {
		return fail(t, "channel", err)
	}
	replies, err := cch.Consume(replyTo, "", true, false, false, false, nil)
	if err != nil {
		return fail(t, "client.consume", err)
	}
	if err := cch.PublishWithContext(ctx, "", reqQ, false, false, amqp.Publishing{
		ReplyTo: replyTo, CorrelationId: "corr-1", Body: []byte("ping")}); err != nil {
		return fail(t, "publish", err)
	}
	got := collect(ctx, replies, 1, 5*time.Second)
	server := "none"
	select {
	case server = <-seenReplyTo:
	default:
	}
	if len(got) == 0 {
		return ok("reply=none server-saw-replyto=%s", server)
	}
	return ok("reply=%s corr=%s server-saw-replyto=%s", got[0].Body, got[0].CorrelationId, server)
}

func txCommit(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, err := open(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	q := name(t, "txc-q")
	if err := declareQueue(ch, c, q, nil); err != nil {
		return fail(t, "queue.declare", err)
	}
	if err := ch.Tx(); err != nil {
		return fail(t, "tx.select", err)
	}
	for _, b := range []string{"a", "b"} {
		if err := ch.PublishWithContext(ctx, "", q, false, false, body(b)); err != nil {
			return fail(t, "publish", err)
		}
	}
	// Give an eager broker time to leak the uncommitted messages.
	before, err := depth(ctx, conn, q, -1, 500*time.Millisecond)
	if err != nil {
		return fail(t, "depth", err)
	}
	if err := ch.TxCommit(); err != nil {
		return fail(t, "tx.commit", err)
	}
	after, err := depth(ctx, conn, q, 2, countSettle)
	if err != nil {
		return fail(t, "depth", err)
	}
	return ok("before-commit:%d after-commit:%d", before, after)
}

func txRollback(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, ch, err := open(ctx, t)
	if err != nil {
		return fail(t, "connect", err)
	}
	defer conn.Close()
	q := name(t, "txr-q")
	if err := declareQueue(ch, c, q, nil); err != nil {
		return fail(t, "queue.declare", err)
	}
	if err := ch.Tx(); err != nil {
		return fail(t, "tx.select", err)
	}
	for _, b := range []string{"a", "b"} {
		if err := ch.PublishWithContext(ctx, "", q, false, false, body(b)); err != nil {
			return fail(t, "publish", err)
		}
	}
	if err := ch.TxRollback(); err != nil {
		return fail(t, "tx.rollback", err)
	}
	rolled, err := depth(ctx, conn, q, -1, 500*time.Millisecond)
	if err != nil {
		return fail(t, "depth", err)
	}
	if err := ch.PublishWithContext(ctx, "", q, false, false, body("c")); err != nil {
		return fail(t, "publish", err)
	}
	if err := ch.TxCommit(); err != nil {
		return fail(t, "tx.commit", err)
	}
	if _, err := depth(ctx, conn, q, 1, countSettle); err != nil {
		return fail(t, "depth", err)
	}
	gch, err := conn.Channel()
	if err != nil {
		return fail(t, "channel", err)
	}
	defer gch.Close()
	got, err := drain(gch, q, 100)
	if err != nil {
		return fail(t, "get", err)
	}
	return ok("after-rollback:%d committed=[%s]", rolled, strings.Join(got, ","))
}

func txAckRollback(ctx context.Context, t Target) Outcome {
	c := &cleanup{t: t}
	defer c.run()
	conn, _, q, err := setupQueue(ctx, t, c, "txack-q", "m1")
	if err != nil {
		return fail(t, "setup", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return fail(t, "channel", err)
	}
	if err := ch.Tx(); err != nil {
		return fail(t, "tx.select", err)
	}
	d, got, err := ch.Get(q, false)
	if err != nil {
		return fail(t, "get", err)
	}
	if !got {
		return ok("get=empty")
	}
	if err := d.Ack(false); err != nil {
		return fail(t, "ack", err)
	}
	if err := ch.TxRollback(); err != nil {
		return fail(t, "tx.rollback", err)
	}
	// The ack was rolled back, so the delivery is still unacked; closing the
	// channel requeues it as redelivered.
	if err := ch.Close(); err != nil {
		return fail(t, "channel.close", err)
	}
	if _, err := depth(ctx, conn, q, 1, countSettle); err != nil {
		return fail(t, "depth", err)
	}
	gch, err := conn.Channel()
	if err != nil {
		return fail(t, "channel", err)
	}
	defer gch.Close()
	again, got2, err := gch.Get(q, true)
	if err != nil {
		return fail(t, "get", err)
	}
	if !got2 {
		return ok("after-rollback=none")
	}
	return ok("after-rollback=%s/%t", again.Body, again.Redelivered)
}
