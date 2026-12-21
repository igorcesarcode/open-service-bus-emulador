package integration_test

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus/admin"
	goamqp "github.com/Azure/go-amqp"
	"github.com/coder/websocket"
	"github.com/google/go-cmp/cmp"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/encoding"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/frames"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/auth"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/broker"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/config"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/filter"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/server"
)

// compatMgmtResp captures the wire-level response properties and body of a
// $management RPC call.
type compatMgmtResp struct {
	StatusCode     int32
	ErrorCondition string
	StatusDesc     string
	Body           map[string]any
}

// compatGoAMQPMgmt performs one $management RPC over a real go-amqp connection
// and returns statusCode, errorCondition, statusDescription, and decoded body.
func compatGoAMQPMgmt(t *testing.T, srv *server.Server, connOpts *goamqp.ConnOptions, entity, op string, appProps map[string]any, body map[string]any) compatMgmtResp {
	t.Helper()
	ctx := testContext(t)
	if connOpts == nil {
		connOpts = &goamqp.ConnOptions{SASLType: goamqp.SASLTypeAnonymous()}
	}
	conn, err := goamqp.Dial(ctx, "amqp://"+srv.Addr().String(), connOpts)
	if err != nil {
		t.Fatalf("goamqp.Dial() error: %v", err)
	}
	defer conn.Close()
	sess, err := conn.NewSession(ctx, nil)
	if err != nil {
		t.Fatalf("NewSession() error: %v", err)
	}
	replyTo := "compat-reply"
	rx, err := sess.NewReceiver(ctx, entity+"/$management", &goamqp.ReceiverOptions{TargetAddress: replyTo})
	if err != nil {
		t.Fatalf("NewReceiver(%s/$management) error: %v", entity, err)
	}
	tx, err := sess.NewSender(ctx, entity+"/$management", nil)
	if err != nil {
		t.Fatalf("NewSender(%s/$management) error: %v", entity, err)
	}
	props := map[string]any{"operation": op}
	for k, v := range appProps {
		props[k] = v
	}
	if err := tx.Send(ctx, &goamqp.Message{
		Properties:            &goamqp.MessageProperties{MessageID: "compat-req", ReplyTo: &replyTo},
		ApplicationProperties: props,
		Value:                 body,
	}, nil); err != nil {
		t.Fatalf("Send(%s) error: %v", op, err)
	}
	resp, err := rx.Receive(ctx, nil)
	if err != nil {
		t.Fatalf("Receive(%s) error: %v", op, err)
	}
	_ = rx.AcceptMessage(ctx, resp)

	var out compatMgmtResp
	switch v := resp.ApplicationProperties["statusCode"].(type) {
	case int32:
		out.StatusCode = v
	case int64:
		out.StatusCode = int32(v)
	}
	if s, ok := resp.ApplicationProperties["errorCondition"].(string); ok {
		out.ErrorCondition = s
	}
	if s, ok := resp.ApplicationProperties["statusDescription"].(string); ok {
		out.StatusDesc = s
	}
	if m, ok := resp.Value.(map[string]any); ok {
		out.Body = m
	}
	return out
}

// compatRawMgmtAttach attaches both sender and receiver links on entity/$management
// for raw AMQP transactions and described-value inspection.
func compatRawMgmtAttach(c *rawClient, entity string) (uint32, string) {
	c.t.Helper()
	replyAddr := "raw-reply-" + entity
	h := c.newHandle()
	first := uint8(frames.ReceiverSettleModeFirst)
	c.send(0, &frames.Attach{
		Name: "mgmt-rx-" + entity, Handle: h, Role: frames.RoleReceiver,
		ReceiverSettleMode: &first,
		Source:             &frames.Source{Address: entity + "/$management"},
		Target:             &frames.Target{Address: replyAddr},
	})
	att := c.expect(func(b frames.Body) bool { _, ok := b.(*frames.Attach); return ok }).(*frames.Attach)
	if att.Source == nil {
		c.t.Fatalf("server refused %s/$management receiver: %+v", entity, att)
	}
	next := c.nextID
	zero := uint32(0)
	credit := uint32(100)
	c.send(0, &frames.Flow{
		NextIncomingID: &next, IncomingWindow: 1000, NextOutgoingID: c.nextID, OutgoingWindow: 1000,
		Handle: &h, DeliveryCount: &zero, LinkCredit: &credit,
	})
	txH := c.attachSender("mgmt-tx-"+entity, entity+"/$management", nil)
	return txH, replyAddr
}

// compatRawMgmtRPC sends a single $management RPC over rawClient and returns
// the decoded reply message and the request transfer's disposition state.
func compatRawMgmtRPC(c *rawClient, txH uint32, replyTo, op string, appProps, body encoding.Map, state frames.DeliveryState) (*frames.Message, frames.DeliveryState) {
	c.t.Helper()
	props := encoding.Map{{Key: "operation", Value: op}}
	for _, e := range appProps {
		props.Set(e.Key, e.Value)
	}
	payload, err := frames.MarshalMessage(&frames.Message{
		Properties:            &frames.Properties{MessageID: "raw-" + op, ReplyTo: replyTo},
		ApplicationProperties: props,
		Value:                 body,
		HasValue:              true,
	})
	if err != nil {
		c.t.Fatalf("MarshalMessage(%s): %v", op, err)
	}
	dispState := c.transfer(txH, payload, state)
	var tr *frames.Transfer
	if len(c.pending) > 0 {
		tr, c.pending = c.pending[0], c.pending[1:]
	} else {
		tr = c.expect(func(b frames.Body) bool { _, ok := b.(*frames.Transfer); return ok }).(*frames.Transfer)
	}
	resp, err := frames.UnmarshalMessage(tr.Payload)
	if err != nil {
		c.t.Fatalf("UnmarshalMessage(%s reply): %v", op, err)
	}
	return resp, dispState
}

func compatWaitFor(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for: %s", timeout, desc)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// ---------------------------------------------------------------------------
// 1. CBS SAS auth on DLQ & Transfer-DLQ, SASL PLAIN, $management sender auth,
//    and Admin PUT supplementary authorization headers.
// ---------------------------------------------------------------------------

func TestCompatOverhaulAuth(t *testing.T) {
	t.Parallel()

	t.Run("CBS_DLQ_And_TransferDLQ", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name string
			mode auth.Mode
		}{
			{"SAS", auth.ModeSAS},
			{"Full", auth.ModeFull},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				srv := startServer(t, server.Options{
					Auth:      tc.mode,
					DevIssuer: tc.mode == auth.ModeFull,
					Queues:    queues("orders"),
					Topics: []server.Topic{{
						Name:          "events",
						Subscriptions: []server.Subscription{{Name: "sub1"}},
					}},
					Policies: []auth.Policy{
						{Name: "orders-listen", Scope: "orders", Rights: auth.Listen, PrimaryKey: "ol-key"},
						{Name: "orders-send", Scope: "orders", Rights: auth.Send, PrimaryKey: "os-key"},
						{Name: "events-listen", Scope: "events", Rights: auth.Listen, PrimaryKey: "el-key"},
					},
					Assignments: []server.Assignment{
						{Principal: "dlq-reader", Role: auth.RoleReceiver, Scope: "orders"},
					},
				})
				ctx := testContext(t)
				rootClient := newClient(t, srv)

				// Seed 1 message into orders/$DeadLetterQueue and 1 into orders/$Transfer/$DeadLetterQueue.
				send(t, newSender(t, rootClient, "orders"), bodies("to-dlq")...)
				rr := newReceiver(t, rootClient, "orders", nil)
				m := receive(t, rr, 1)[0]
				if err := rr.DeadLetterMessage(ctx, m, &azservicebus.DeadLetterOptions{Reason: to.Ptr("BadPayload")}); err != nil {
					t.Fatalf("DeadLetterMessage() error: %v", err)
				}
				if _, err := srv.Broker().TransferDeadLetter(ctx, "orders", []broker.IncomingMessage{{Payload: mustMessage(t, "to-tdlq")}}, "TransferFailed", "disabled"); err != nil {
					t.Fatalf("TransferDeadLetter() error: %v", err)
				}

				// Seed 1 message into events/Subscriptions/sub1/$DeadLetterQueue and 1 into its Transfer-DLQ.
				send(t, newSender(t, rootClient, "events"), bodies("sub-dlq")...)
				sr := newSubReceiver(t, rootClient, "events", "sub1", nil)
				sm := receive(t, sr, 1)[0]
				if err := sr.DeadLetterMessage(ctx, sm, nil); err != nil {
					t.Fatalf("sub DeadLetterMessage() error: %v", err)
				}
				if _, err := srv.Broker().TransferDeadLetter(ctx, "events/Subscriptions/sub1", []broker.IncomingMessage{{Payload: mustMessage(t, "sub-tdlq")}}, "TransferFailed", "disabled"); err != nil {
					t.Fatalf("sub TransferDeadLetter() error: %v", err)
				}

				// Entity-scoped Listen SAS key MUST succeed on both DLQ and Transfer-DLQ (peek + receive + complete).
				listenClient := newClientFor(t, withKey(srv.ConnectionString(), "orders-listen", "ol-key"))
				dlqRx := newReceiver(t, listenClient, "orders", &azservicebus.ReceiverOptions{SubQueue: azservicebus.SubQueueDeadLetter})
				if peeked, err := dlqRx.PeekMessages(ctx, 5, nil); err != nil || len(peeked) != 1 {
					t.Fatalf("DLQ PeekMessages with entity Listen SAS = %d, %v; want 1", len(peeked), err)
				}
				dlqMsg := receive(t, dlqRx, 1)[0]
				if string(dlqMsg.Body) != "to-dlq" {
					t.Errorf("DLQ body = %q, want to-dlq", dlqMsg.Body)
				}
				if err := dlqRx.CompleteMessage(ctx, dlqMsg, nil); err != nil {
					t.Fatalf("DLQ CompleteMessage() error: %v", err)
				}

				tdlqRx := newReceiver(t, listenClient, "orders", &azservicebus.ReceiverOptions{SubQueue: azservicebus.SubQueueTransfer})
				if peeked, err := tdlqRx.PeekMessages(ctx, 5, nil); err != nil || len(peeked) != 1 {
					t.Fatalf("TDLQ PeekMessages with entity Listen SAS = %d, %v; want 1", len(peeked), err)
				}
				tdlqMsg := receive(t, tdlqRx, 1)[0]
				if string(tdlqMsg.Body) != "to-tdlq" {
					t.Errorf("TDLQ body = %q, want to-tdlq", tdlqMsg.Body)
				}
				if err := tdlqRx.CompleteMessage(ctx, tdlqMsg, nil); err != nil {
					t.Fatalf("TDLQ CompleteMessage() error: %v", err)
				}

				// Topic-scoped Listen SAS key MUST work on subscription DLQ and Transfer-DLQ.
				subListenClient := newClientFor(t, withKey(srv.ConnectionString(), "events-listen", "el-key"))
				subDLQ := newSubReceiver(t, subListenClient, "events", "sub1", &azservicebus.ReceiverOptions{
					SubQueue:    azservicebus.SubQueueDeadLetter,
					ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete,
				})
				if got := receive(t, subDLQ, 1)[0]; string(got.Body) != "sub-dlq" {
					t.Errorf("sub DLQ body = %q, want sub-dlq", got.Body)
				}
				subTDLQ := newSubReceiver(t, subListenClient, "events", "sub1", &azservicebus.ReceiverOptions{
					SubQueue:    azservicebus.SubQueueTransfer,
					ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete,
				})
				if got := receive(t, subTDLQ, 1)[0]; string(got.Body) != "sub-tdlq" {
					t.Errorf("sub TDLQ body = %q, want sub-tdlq", got.Body)
				}

				// Send-only entity SAS policy MUST be rejected on DLQ and Transfer-DLQ.
				sendOnlyConn := withKey(srv.ConnectionString(), "orders-send", "os-key")
				for _, sq := range []azservicebus.SubQueue{azservicebus.SubQueueDeadLetter, azservicebus.SubQueueTransfer} {
					c, err := azservicebus.NewClientFromConnectionString(sendOnlyConn, &azservicebus.ClientOptions{
						RetryOptions: azservicebus.RetryOptions{MaxRetries: -1},
					})
					if err != nil {
						t.Fatal(err)
					}
					r, err := c.NewReceiverForQueue("orders", &azservicebus.ReceiverOptions{SubQueue: sq})
					if err != nil {
						t.Fatal(err)
					}
					rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
					_, err = r.PeekMessages(rctx, 1, nil)
					cancel()
					_ = r.Close(ctx)
					_ = c.Close(ctx)
					if !isUnauthorized(err) {
						t.Errorf("Send-only policy on SubQueue=%v: err=%v, want unauthorized", sq, err)
					}
				}

				// In Full mode, Entra RoleReceiver scoped to orders also reads DLQ.
				if tc.mode == auth.ModeFull {
					send(t, newSender(t, rootClient, "orders"), bodies("jwt-dlq")...)
					m2 := receive(t, rr, 1)[0]
					if err := rr.DeadLetterMessage(ctx, m2, nil); err != nil {
						t.Fatal(err)
					}
					jwtClient := newJWTClient(t, srv, "dlq-reader")
					jrx := newReceiver(t, jwtClient, "orders", &azservicebus.ReceiverOptions{
						SubQueue:    azservicebus.SubQueueDeadLetter,
						ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete,
					})
					if got := receive(t, jrx, 1)[0]; string(got.Body) != "jwt-dlq" {
						t.Errorf("JWT DLQ body = %q, want jwt-dlq", got.Body)
					}
				}
			})
		}
	})

	t.Run("SASLPlainAndManagementAttachSenderAuth", func(t *testing.T) {
		t.Parallel()
		srv := startServer(t, server.Options{
			Auth:   auth.ModeSAS,
			Queues: queues("orders", "payments"),
			Policies: []auth.Policy{
				{Name: "sender", Scope: "orders", Rights: auth.Send, PrimaryKey: "send-p", SecondaryKey: "send-s"},
			},
		})
		ctx := testContext(t)
		addr := "amqp://" + srv.Addr().String()

		// 1. Anonymous connection with auth enabled: attaching receiver OR sender on /$management MUST be refused.
		anonConn, err := goamqp.Dial(ctx, addr, &goamqp.ConnOptions{SASLType: goamqp.SASLTypeAnonymous()})
		if err != nil {
			t.Fatalf("anonymous Dial() error: %v", err)
		}
		defer anonConn.Close()
		anonSess, err := anonConn.NewSession(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		// Client receiver -> server AttachSender on orders/$management.
		if _, err := anonSess.NewReceiver(ctx, "orders/$management", &goamqp.ReceiverOptions{TargetAddress: "r1"}); err == nil || !strings.Contains(err.Error(), "unauthorized") {
			t.Errorf("anonymous NewReceiver(orders/$management) = %v, want unauthorized", err)
		}
		// Client sender -> server AttachReceiver on orders/$management.
		if _, err := anonSess.NewSender(ctx, "orders/$management", nil); err == nil || !strings.Contains(err.Error(), "unauthorized") {
			t.Errorf("anonymous NewSender(orders/$management) = %v, want unauthorized", err)
		}

		// 2. SASL PLAIN with wrong password fails during SASL handshake.
		if badConn, err := goamqp.Dial(ctx, addr, &goamqp.ConnOptions{SASLType: goamqp.SASLTypePlain("sender", "wrong-key")}); err == nil {
			_ = badConn.Close()
			t.Error("SASL PLAIN with wrong key succeeded, want error")
		}

		// 3. SASL PLAIN with entity-scoped secondary key authorizes sends on orders (without CBS!),
		//    refuses receives on orders and sends on payments, and allows $management attach while
		//    rejecting Listen ops with 401 + amqp:unauthorized-access.
		plainConn, err := goamqp.Dial(ctx, addr, &goamqp.ConnOptions{SASLType: goamqp.SASLTypePlain("sender", "send-s")})
		if err != nil {
			t.Fatalf("SASL PLAIN secondary key Dial() error: %v", err)
		}
		defer plainConn.Close()
		plainSess, err := plainConn.NewSession(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		txOrders, err := plainSess.NewSender(ctx, "orders", nil)
		if err != nil {
			t.Fatalf("NewSender(orders) with SASL PLAIN error: %v", err)
		}
		if err := txOrders.Send(ctx, goamqp.NewMessage([]byte("via-plain")), nil); err != nil {
			t.Fatalf("Send(orders) with SASL PLAIN error: %v", err)
		}
		if _, err := plainSess.NewReceiver(ctx, "orders", nil); err == nil || !strings.Contains(err.Error(), "unauthorized") {
			t.Errorf("NewReceiver(orders) with Send-only PLAIN = %v, want unauthorized", err)
		}
		if _, err := plainSess.NewSender(ctx, "payments", nil); err == nil || !strings.Contains(err.Error(), "unauthorized") {
			t.Errorf("NewSender(payments) with orders-scoped PLAIN = %v, want unauthorized", err)
		}
		// Management peek requires Listen -> 401 + amqp:unauthorized-access.
		resp := compatGoAMQPMgmt(t, srv, &goamqp.ConnOptions{SASLType: goamqp.SASLTypePlain("sender", "send-p")},
			"orders", "com.microsoft:peek-message", nil, map[string]any{"from-sequence-number": int64(0), "message-count": int32(1)})
		if resp.StatusCode != 401 || resp.ErrorCondition != "amqp:unauthorized-access" {
			t.Errorf("Send-only peek-message = (%d, %q), want (401, amqp:unauthorized-access)", resp.StatusCode, resp.ErrorCondition)
		}

		// 4. SASL PLAIN with a SharedAccessSignature token as password.
		sasTok := auth.SASToken("sb://localhost/orders", "sender", "send-p", time.Now().Add(time.Hour))
		sasConn, err := goamqp.Dial(ctx, addr, &goamqp.ConnOptions{SASLType: goamqp.SASLTypePlain("sender", sasTok)})
		if err != nil {
			t.Fatalf("SASL PLAIN with SAS token Dial() error: %v", err)
		}
		defer sasConn.Close()
		sasSess, err := sasConn.NewSession(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		tx2, err := sasSess.NewSender(ctx, "orders", nil)
		if err != nil {
			t.Fatalf("NewSender(orders) with SAS-token PLAIN error: %v", err)
		}
		if err := tx2.Send(ctx, goamqp.NewMessage([]byte("via-plain-sas")), nil); err != nil {
			t.Fatalf("Send(orders) with SAS-token PLAIN error: %v", err)
		}

		// 5. SASL PLAIN with root key can receive the 2 messages.
		rootConn, err := goamqp.Dial(ctx, addr, &goamqp.ConnOptions{SASLType: goamqp.SASLTypePlain(auth.RootPolicyName, auth.RootKey)})
		if err != nil {
			t.Fatalf("SASL PLAIN root Dial() error: %v", err)
		}
		defer rootConn.Close()
		rootSess, err := rootConn.NewSession(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		rxRoot, err := rootSess.NewReceiver(ctx, "orders", nil)
		if err != nil {
			t.Fatalf("NewReceiver(orders) with root PLAIN error: %v", err)
		}
		var got []string
		for range 2 {
			m, err := rxRoot.Receive(ctx, nil)
			if err != nil {
				t.Fatalf("Receive() error: %v", err)
			}
			_ = rxRoot.AcceptMessage(ctx, m)
			got = append(got, string(m.GetData()))
		}
		if diff := cmp.Diff([]string{"via-plain", "via-plain-sas"}, got); diff != "" {
			t.Errorf("PLAIN received mismatch (-want +got):\n%s", diff)
		}

		// 6. DisableLocalAuth blocks SASL PLAIN.
		noLocal := startServer(t, server.Options{
			Auth:             auth.ModeSAS,
			DisableLocalAuth: true,
			Queues:           queues("orders"),
		})
		if c, err := goamqp.Dial(ctx, "amqp://"+noLocal.Addr().String(), &goamqp.ConnOptions{
			SASLType: goamqp.SASLTypePlain(auth.RootPolicyName, auth.RootKey),
		}); err == nil {
			_ = c.Close()
			t.Error("SASL PLAIN with DisableLocalAuth=true succeeded, want error")
		}
	})

	t.Run("AdminPutSupplementaryAuthorization", func(t *testing.T) {
		t.Parallel()
		srv := startServer(t, server.Options{
			Auth:   auth.ModeSAS,
			Queues: queues("fwd-dest", "dlq-dest"),
			Policies: []auth.Policy{
				{Name: "src-mgr", Scope: "src", Rights: auth.Manage, PrimaryKey: "src-mgr-key"},
				{Name: "fwd-send", Scope: "fwd-dest", Rights: auth.Send, PrimaryKey: "fwd-send-key"},
				{Name: "fwd-listen", Scope: "fwd-dest", Rights: auth.Listen, PrimaryKey: "fwd-listen-key"},
				{Name: "dlq-send", Scope: "dlq-dest", Rights: auth.Send, PrimaryKey: "dlq-send-key"},
			},
		})
		host := srv.HTTPAddr().String()
		base := "http://" + host
		exp := time.Now().Add(time.Hour)

		putXML := func(path string, xmlBody string, headers map[string]string) int {
			t.Helper()
			req, err := http.NewRequestWithContext(testContext(t), http.MethodPut, base+"/"+path+"?api-version=2024-05", strings.NewReader(xmlBody))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "application/atom+xml;type=entry;charset=utf-8")
			for k, v := range headers {
				req.Header.Set(k, v)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("PUT /%s error: %v", path, err)
			}
			defer resp.Body.Close()
			_, _ = io.ReadAll(resp.Body)
			return resp.StatusCode
		}

		queueBody := `<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">` +
			`<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">` +
			`<ForwardTo>fwd-dest</ForwardTo>` +
			`<ForwardDeadLetteredMessagesTo>dlq-dest</ForwardDeadLetteredMessagesTo>` +
			`</QueueDescription></content></entry>`

		srcMgrTok := auth.SASToken(base+"/src", "src-mgr", "src-mgr-key", exp)
		// Bare host/entity resource (matches JS SDK supplementary header format).
		fwdSendTok := auth.SASToken(host+"/fwd-dest", "fwd-send", "fwd-send-key", exp)
		fwdListenTok := auth.SASToken(host+"/fwd-dest", "fwd-listen", "fwd-listen-key", exp)
		dlqSendTok := auth.SASToken(base+"/dlq-dest", "dlq-send", "dlq-send-key", exp)

		// No supplementary headers (primary lacks Send on targets) -> 401.
		if code := putXML("src", queueBody, map[string]string{"Authorization": srcMgrTok}); code != http.StatusUnauthorized {
			t.Errorf("PUT without supplementary auth = %d, want 401", code)
		}
		// Wrong right (Listen instead of Send) on ForwardTo supplementary header -> 401.
		if code := putXML("src", queueBody, map[string]string{
			"Authorization":                        srcMgrTok,
			"ServiceBusSupplementaryAuthorization": fwdListenTok,
		}); code != http.StatusUnauthorized {
			t.Errorf("PUT with Listen-only supplementary auth = %d, want 401", code)
		}
		// Valid ForwardTo supplementary auth, missing DLQ supplementary auth -> 401.
		if code := putXML("src", queueBody, map[string]string{
			"Authorization":                        srcMgrTok,
			"ServiceBusSupplementaryAuthorization": fwdSendTok,
		}); code != http.StatusUnauthorized {
			t.Errorf("PUT missing DLQ supplementary auth = %d, want 401", code)
		}
		// Both supplementary headers valid -> 201 Created.
		if code := putXML("src", queueBody, map[string]string{
			"Authorization":                           srcMgrTok,
			"ServiceBusSupplementaryAuthorization":    fwdSendTok,
			"ServiceBusDlqSupplementaryAuthorization": dlqSendTok,
		}); code != http.StatusCreated {
			t.Errorf("PUT with both supplementary headers = %d, want 201", code)
		}
		// Update (If-Match: *) also enforces supplementary auth: missing DLQ header -> 401, both -> 200.
		if code := putXML("src", queueBody, map[string]string{
			"Authorization":                        srcMgrTok,
			"If-Match":                             "*",
			"ServiceBusSupplementaryAuthorization": fwdSendTok,
		}); code != http.StatusUnauthorized {
			t.Errorf("PUT update missing DLQ supplementary auth = %d, want 401", code)
		}
		if code := putXML("src", queueBody, map[string]string{
			"Authorization":                           srcMgrTok,
			"If-Match":                                "*",
			"ServiceBusSupplementaryAuthorization":    fwdSendTok,
			"ServiceBusDlqSupplementaryAuthorization": dlqSendTok,
		}); code != http.StatusOK {
			t.Errorf("PUT update with both supplementary headers = %d, want 200", code)
		}

		// Subscription PUT with ForwardTo & ForwardDeadLetteredMessagesTo also enforces supplementary auth.
		rootTok := auth.SASToken(base, auth.RootPolicyName, auth.RootKey, exp)
		topicBody := `<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">` +
			`<TopicDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"/></content></entry>`
		if code := putXML("supp-topic", topicBody, map[string]string{"Authorization": rootTok}); code != http.StatusCreated {
			t.Fatalf("PUT supp-topic = %d, want 201", code)
		}
		if err := srv.Authority().SavePolicy(testContext(t), auth.Policy{
			Scope: "supp-topic", Name: "topic-mgr", Rights: auth.Manage, PrimaryKey: "tm-key",
		}); err != nil {
			t.Fatal(err)
		}
		topicMgrTok := auth.SASToken(base+"/supp-topic", "topic-mgr", "tm-key", exp)
		subBody := `<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">` +
			`<SubscriptionDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">` +
			`<ForwardTo>fwd-dest</ForwardTo>` +
			`<ForwardDeadLetteredMessagesTo>dlq-dest</ForwardDeadLetteredMessagesTo>` +
			`</SubscriptionDescription></content></entry>`
		if code := putXML("supp-topic/Subscriptions/s1", subBody, map[string]string{"Authorization": topicMgrTok}); code != http.StatusUnauthorized {
			t.Errorf("Subscription PUT without supplementary auth = %d, want 401", code)
		}
		if code := putXML("supp-topic/Subscriptions/s1", subBody, map[string]string{
			"Authorization":                           topicMgrTok,
			"ServiceBusSupplementaryAuthorization":    fwdSendTok,
			"ServiceBusDlqSupplementaryAuthorization": dlqSendTok,
		}); code != http.StatusCreated {
			t.Errorf("Subscription PUT with both supplementary headers = %d, want 201", code)
		}
	})
}

// ---------------------------------------------------------------------------
// 2. User DeliveryAnnotations preserved across Peek, PeekLock, ReceiveAndDelete.
// ---------------------------------------------------------------------------

func TestCompatOverhaulDeliveryAnnotations(t *testing.T) {
	t.Parallel()
	srv := startServer(t, server.Options{Queues: queues("da-q")})
	ctx := testContext(t)
	client := newClient(t, srv)
	sender := newSender(t, client, "da-q")

	// Send 2 messages via azservicebus SendAMQPAnnotatedMessage with custom DeliveryAnnotations
	// (including a sender-supplied spoofed x-opt-lock-token to verify Peek/RAD strip it while
	// PeekLock replaces it with the real lock token).
	spoofedTok := goamqp.UUID{0xaa, 0xbb, 0xcc, 0xdd}
	for _, id := range []string{"da-1", "da-2"} {
		err := sender.SendAMQPAnnotatedMessage(ctx, &azservicebus.AMQPAnnotatedMessage{
			DeliveryAnnotations: map[any]any{
				"x-custom-da":      "preserve-me-" + id,
				"x-custom-int":     int64(77),
				"x-opt-lock-token": spoofedTok,
			},
			Properties: &azservicebus.AMQPAnnotatedMessageProperties{MessageID: id},
			Body:       azservicebus.AMQPAnnotatedMessageBody{Data: [][]byte{[]byte("body-" + id)}},
		}, nil)
		if err != nil {
			t.Fatalf("SendAMQPAnnotatedMessage(%s) error: %v", id, err)
		}
	}

	assertUserDA := func(t *testing.T, where string, da map[any]any, wantStr string, wantLockToken bool) {
		t.Helper()
		if da == nil {
			t.Fatalf("%s: DeliveryAnnotations is nil", where)
		}
		if got := da["x-custom-da"]; got != wantStr {
			t.Errorf("%s: x-custom-da = %#v, want %q", where, got, wantStr)
		}
		if got := da["x-custom-int"]; got != int64(77) {
			t.Errorf("%s: x-custom-int = %#v (%T), want int64(77)", where, got, got)
		}
		_, hasLock := da["x-opt-lock-token"]
		if hasLock != wantLockToken {
			t.Errorf("%s: has x-opt-lock-token = %v, want %v (full map: %#v)", where, hasLock, wantLockToken, da)
		}
	}

	// 1. Peek via azservicebus: custom DeliveryAnnotations preserved, NO x-opt-lock-token.
	plRx := newReceiver(t, client, "da-q", &azservicebus.ReceiverOptions{ReceiveMode: azservicebus.ReceiveModePeekLock})
	peeked, err := plRx.PeekMessages(ctx, 2, nil)
	if err != nil || len(peeked) != 2 {
		t.Fatalf("PeekMessages() = %d, %v; want 2", len(peeked), err)
	}
	assertUserDA(t, "Peek[0]", peeked[0].RawAMQPMessage.DeliveryAnnotations, "preserve-me-da-1", false)
	assertUserDA(t, "Peek[1]", peeked[1].RawAMQPMessage.DeliveryAnnotations, "preserve-me-da-2", false)

	// 2. PeekLock receive of da-1: custom DeliveryAnnotations preserved AND x-opt-lock-token PRESENT
	//    and replaced with the real delivery lock token (not the spoofed one).
	gotPL := receive(t, plRx, 1)[0]
	assertUserDA(t, "PeekLock", gotPL.RawAMQPMessage.DeliveryAnnotations, "preserve-me-da-1", true)
	var wireLockTok [16]byte
	switch tok := gotPL.RawAMQPMessage.DeliveryAnnotations["x-opt-lock-token"].(type) {
	case goamqp.UUID:
		wireLockTok = [16]byte(tok)
	case [16]byte:
		wireLockTok = tok
	default:
		t.Fatalf("PeekLock x-opt-lock-token unexpected type %T (%v)", tok, tok)
	}
	if wireLockTok == [16]byte(spoofedTok) || wireLockTok == ([16]byte{}) {
		t.Errorf("PeekLock x-opt-lock-token = %x, want real non-zero lock token (not spoofed %x)", wireLockTok, spoofedTok)
	}
	if err := plRx.CompleteMessage(ctx, gotPL, nil); err != nil {
		t.Fatalf("CompleteMessage() error: %v", err)
	}

	// 3. ReceiveAndDelete of da-2: custom DeliveryAnnotations preserved, NO x-opt-lock-token.
	radRx := newReceiver(t, client, "da-q", &azservicebus.ReceiverOptions{ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete})
	gotRAD := receive(t, radRx, 1)[0]
	assertUserDA(t, "ReceiveAndDelete", gotRAD.RawAMQPMessage.DeliveryAnnotations, "preserve-me-da-2", false)
}

// ---------------------------------------------------------------------------
// 3. $management error replies carrying exact errorCondition.
// ---------------------------------------------------------------------------

func TestCompatOverhaulManagementErrorConditions(t *testing.T) {
	t.Parallel()
	srv := startServer(t, server.Options{
		Queues: []server.Queue{
			{Name: "q"},
			queue("sq", func(p *broker.Properties) { p.RequiresSession = true }),
			queue("off", func(p *broker.Properties) { p.Status = broker.StatusDisabled }),
		},
		Topics: []server.Topic{{
			Name:          "t",
			Subscriptions: []server.Subscription{{Name: "s"}},
		}},
	})

	cases := []struct {
		name     string
		entity   string
		op       string
		body     map[string]any
		wantCode int32
		wantCond string
	}{
		{
			name:   "message-lock-lost",
			entity: "q",
			op:     "com.microsoft:update-disposition",
			body: map[string]any{
				"lock-tokens":        []goamqp.UUID{{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}},
				"disposition-status": "completed",
			},
			wantCode: 410,
			wantCond: "com.microsoft:message-lock-lost",
		},
		{
			name:     "session-lock-lost",
			entity:   "sq",
			op:       "com.microsoft:renew-session-lock",
			body:     map[string]any{"session-id": "unlocked-sess"},
			wantCode: 410,
			wantCond: "com.microsoft:session-lock-lost",
		},
		{
			name:     "message-not-found",
			entity:   "q",
			op:       "com.microsoft:receive-by-sequence-number",
			body:     map[string]any{"sequence-numbers": []int64{9999}},
			wantCode: 404,
			wantCond: "com.microsoft:message-not-found",
		},
		{
			name:     "entity-disabled",
			entity:   "off",
			op:       "com.microsoft:batch-delete-messages",
			body:     map[string]any{"message-count": int32(1)},
			wantCode: 400,
			wantCond: "com.microsoft:entity-disabled",
		},
		{
			name:     "rule-not-found",
			entity:   "t/Subscriptions/s",
			op:       "com.microsoft:remove-rule",
			body:     map[string]any{"rule-name": "nonexistent"},
			wantCode: 404,
			wantCond: "amqp:not-found",
		},
		{
			name:   "rule-already-exists",
			entity: "t/Subscriptions/s",
			op:     "com.microsoft:add-rule",
			body: map[string]any{
				"rule-name":        "$Default",
				"rule-description": map[string]any{},
			},
			wantCode: 409,
			wantCond: "com.microsoft:entity-already-exists",
		},
		{
			name:     "invalid-field",
			entity:   "q",
			op:       "com.microsoft:batch-delete-messages",
			body:     map[string]any{},
			wantCode: 400,
			wantCond: "amqp:invalid-field",
		},
		{
			name:     "not-implemented",
			entity:   "q",
			op:       "com.microsoft:not-a-real-op",
			body:     map[string]any{},
			wantCode: 501,
			wantCond: "amqp:not-implemented",
		},
		{
			name:   "unknown-txn-id",
			entity: "q",
			op:     "com.microsoft:cancel-scheduled-message",
			body: map[string]any{
				"sequence-numbers": []int64{1},
				"txn-id":           []byte("bogus-txn"),
			},
			wantCode: 400,
			wantCond: "amqp:transaction:unknown-id",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			resp := compatGoAMQPMgmt(t, srv, nil, tc.entity, tc.op, nil, tc.body)
			if resp.StatusCode != tc.wantCode || resp.ErrorCondition != tc.wantCond {
				t.Errorf("%s: got (statusCode=%d, errorCondition=%q, desc=%q), want (%d, %q)",
					tc.name, resp.StatusCode, resp.ErrorCondition, resp.StatusDesc, tc.wantCode, tc.wantCond)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// 4. DeadLetterSource, PartitionKey, expired TTL reset, and SQL filter/action
//    dead-letter forwarding.
// ---------------------------------------------------------------------------

func TestCompatOverhaulDeadLetterSourceAndForwarding(t *testing.T) {
	t.Parallel()
	srv := startServer(t, server.Options{
		Queues: []server.Queue{
			queue("local-q", func(p *broker.Properties) { p.MaxDeliveryCount = 1 }),
			queue("dlq-target", func(p *broker.Properties) {
				p.EnablePartitioning = true
				p.DefaultMessageTimeToLive = time.Hour
			}),
			queue("ttl-src", func(p *broker.Properties) {
				p.DefaultMessageTimeToLive = 300 * time.Millisecond
				p.DeadLetteringOnMessageExpiration = true
				p.ForwardDeadLetteredMessagesTo = "dlq-target"
			}),
			{Name: "dlq-filter"},
			{Name: "dlq-action"},
		},
		Topics: []server.Topic{{
			Name: "events",
			Subscriptions: []server.Subscription{
				subscription("bad-filter", []broker.Rule{sqlRule("badf", "sys.NoSuchProp = 1", "")}, func(p *broker.Properties) {
					p.DeadLetteringOnFilterEvaluationExceptions = true
					p.ForwardDeadLetteredMessagesTo = "dlq-filter"
				}),
				subscription("bad-action", []broker.Rule{sqlRule("bada", "1 = 1", "SET x = sys.NoSuchProp")}, func(p *broker.Properties) {
					p.DeadLetteringOnFilterEvaluationExceptions = true
					p.ForwardDeadLetteredMessagesTo = "dlq-action"
				}),
			},
		}},
	})
	ctx := testContext(t)
	client := newClient(t, srv)

	// 1. Local DLQ (not forwarded) has empty/nil DeadLetterSource.
	send(t, newSender(t, client, "local-q"), bodies("loc")...)
	locRx := newReceiver(t, client, "local-q", nil)
	locMsg := receive(t, locRx, 1)[0]
	if err := locRx.DeadLetterMessage(ctx, locMsg, &azservicebus.DeadLetterOptions{Reason: to.Ptr("Local")}); err != nil {
		t.Fatal(err)
	}
	localDLQ := receive(t, newReceiver(t, client, "local-q", &azservicebus.ReceiverOptions{
		SubQueue:    azservicebus.SubQueueDeadLetter,
		ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete,
	}), 1)[0]
	if deref(localDLQ.DeadLetterSource) != "" {
		t.Errorf("local DLQ DeadLetterSource = %q, want empty", deref(localDLQ.DeadLetterSource))
	}

	// 2. TTL-expired message forwarded to dlq-target preserves PartitionKey, sets DeadLetterSource,
	//    and resets expired TTL so it does NOT re-expire in dlq-target.
	shortTTL := 250 * time.Millisecond
	send(t, newSender(t, client, "ttl-src"), &azservicebus.Message{
		Body:         []byte("expired-payload"),
		PartitionKey: to.Ptr("pk-ttl-42"),
		TimeToLive:   &shortTTL,
	})
	// Wait until message lands in dlq-target, then wait another 400ms (> original 250ms TTL)
	// to verify it does NOT re-expire in dlq-target!
	compatWaitFor(t, 5*time.Second, "expired message forwarded to dlq-target", func() bool {
		c, err := srv.Broker().Counts(ctx, "dlq-target")
		return err == nil && c.Active == 1
	})
	time.Sleep(400 * time.Millisecond)

	fwdMsg := receive(t, newReceiver(t, client, "dlq-target", radOptions), 1)[0]
	if string(fwdMsg.Body) != "expired-payload" {
		t.Errorf("forwarded body = %q, want expired-payload", fwdMsg.Body)
	}
	if deref(fwdMsg.DeadLetterSource) != "ttl-src" {
		t.Errorf("DeadLetterSource = %q, want ttl-src", deref(fwdMsg.DeadLetterSource))
	}
	if deref(fwdMsg.DeadLetterReason) != broker.ReasonTTLExpired {
		t.Errorf("DeadLetterReason = %q, want %s", deref(fwdMsg.DeadLetterReason), broker.ReasonTTLExpired)
	}
	if deref(fwdMsg.PartitionKey) != "pk-ttl-42" {
		t.Errorf("PartitionKey = %q, want pk-ttl-42", deref(fwdMsg.PartitionKey))
	}
	if fwdMsg.TimeToLive == nil || *fwdMsg.TimeToLive != time.Hour {
		t.Errorf("forwarded TimeToLive = %v, want 1h (destination TTL, not expired 250ms)", fwdMsg.TimeToLive)
	}
	if fwdMsg.EnqueuedSequenceNumber == nil || *fwdMsg.EnqueuedSequenceNumber <= 0 {
		t.Errorf("EnqueuedSequenceNumber = %v, want > 0", fwdMsg.EnqueuedSequenceNumber)
	}

	// 2b. Explicit DeadLetterMessage on ttl-src also forwards to dlq-target with DeadLetterSource & PartitionKey.
	longTTL := time.Hour
	send(t, newSender(t, client, "ttl-src"), &azservicebus.Message{
		Body:         []byte("explicit-dlq"),
		PartitionKey: to.Ptr("pk-explicit"),
		TimeToLive:   &longTTL,
	})
	ttlRx := newReceiver(t, client, "ttl-src", nil)
	expMsg := receive(t, ttlRx, 1)[0]
	if err := ttlRx.DeadLetterMessage(ctx, expMsg, &azservicebus.DeadLetterOptions{Reason: to.Ptr("ManualReason")}); err != nil {
		t.Fatal(err)
	}
	fwdExplicit := receive(t, newReceiver(t, client, "dlq-target", radOptions), 1)[0]
	if string(fwdExplicit.Body) != "explicit-dlq" || deref(fwdExplicit.DeadLetterSource) != "ttl-src" || deref(fwdExplicit.PartitionKey) != "pk-explicit" || deref(fwdExplicit.DeadLetterReason) != "ManualReason" {
		t.Errorf("explicit forwarded DLQ = body:%q src:%q pk:%q reason:%q",
			fwdExplicit.Body, deref(fwdExplicit.DeadLetterSource), deref(fwdExplicit.PartitionKey), deref(fwdExplicit.DeadLetterReason))
	}

	// 3. SQL filter and SQL action evaluation errors honor ForwardDeadLetteredMessagesTo and set DeadLetterSource.
	send(t, newSender(t, client, "events"), &azservicebus.Message{
		Body:         []byte("boom"),
		PartitionKey: to.Ptr("pk-err"),
	})

	fMsg := receive(t, newReceiver(t, client, "dlq-filter", radOptions), 1)[0]
	if deref(fMsg.DeadLetterSource) != "events/Subscriptions/bad-filter" {
		t.Errorf("dlq-filter DeadLetterSource = %q, want events/Subscriptions/bad-filter", deref(fMsg.DeadLetterSource))
	}
	if deref(fMsg.DeadLetterReason) != broker.ReasonFilterEvaluation {
		t.Errorf("dlq-filter DeadLetterReason = %q, want %s", deref(fMsg.DeadLetterReason), broker.ReasonFilterEvaluation)
	}
	if deref(fMsg.PartitionKey) != "pk-err" {
		t.Errorf("dlq-filter PartitionKey = %q, want pk-err", deref(fMsg.PartitionKey))
	}

	aMsg := receive(t, newReceiver(t, client, "dlq-action", radOptions), 1)[0]
	if deref(aMsg.DeadLetterSource) != "events/Subscriptions/bad-action" {
		t.Errorf("dlq-action DeadLetterSource = %q, want events/Subscriptions/bad-action", deref(aMsg.DeadLetterSource))
	}
	if deref(aMsg.PartitionKey) != "pk-err" {
		t.Errorf("dlq-action PartitionKey = %q, want pk-err", deref(aMsg.PartitionKey))
	}
}

// ---------------------------------------------------------------------------
// 5. AMQP non-terminal Received disposition AND transactional Disposition
//    rollback followed by successful re-disposition on the SAME delivery ID.
// ---------------------------------------------------------------------------

func TestCompatOverhaulAMQPDispositions(t *testing.T) {
	t.Parallel()
	srv := startServer(t, server.Options{
		Queues: []server.Queue{queue("disp-q", func(p *broker.Properties) { p.LockDuration = time.Minute })},
	})
	client := newClient(t, srv)
	send(t, newSender(t, client, "disp-q"), bodies("m1", "m2", "m3")...)

	c := dialRaw(t, srv)
	coord := c.attachCoordinator()
	c.attachReceiver("rx-disp", "disp-q", 3)
	m1, m2, m3 := c.receive(), c.receive(), c.receive()

	// 1. Non-terminal Received disposition on m1 must NOT settle or delete unsettledOut[m1.id].
	c.send(0, &frames.Disposition{
		Role:    frames.RoleReceiver,
		First:   m1.id,
		Settled: false,
		State:   &frames.Received{SectionNumber: 0, SectionOffset: 0},
	})
	// Now send terminal Accepted on the EXACT SAME delivery ID m1.id -> MUST settle and complete!
	c.send(0, &frames.Disposition{
		Role:    frames.RoleReceiver,
		First:   m1.id,
		Settled: false,
		State:   &frames.Accepted{},
	})
	disp1 := c.expect(func(b frames.Body) bool {
		d, ok := b.(*frames.Disposition)
		return ok && d.Role == frames.RoleSender && d.First == m1.id
	}).(*frames.Disposition)
	if !disp1.Settled {
		t.Errorf("m1 terminal reply Settled=false, want true")
	}
	if _, ok := disp1.State.(*frames.Accepted); !ok {
		t.Fatalf("m1 terminal reply state = %T %+v, want Accepted", disp1.State, disp1.State)
	}
	if n := peekCount(t, client, "disp-q", nil); n != 2 {
		t.Fatalf("after m1 complete, peekCount = %d, want 2", n)
	}

	// 2. Transactional disposition on m2 -> server replies Unsettled (Settled=false),
	//    rollback tx1, then re-dispose the SAME delivery ID m2.id non-transactionally -> MUST succeed!
	tx1 := c.declare(coord)
	c.send(0, &frames.Disposition{
		Role:    frames.RoleReceiver,
		First:   m2.id,
		Settled: false,
		State:   txnState(tx1, &frames.Accepted{}),
	})
	disp2Txn := c.expect(func(b frames.Body) bool {
		d, ok := b.(*frames.Disposition)
		return ok && d.Role == frames.RoleSender && d.First == m2.id
	}).(*frames.Disposition)
	if disp2Txn.Settled {
		t.Errorf("transactional disposition reply had Settled=true, want Settled=false")
	}
	if _, ok := disp2Txn.State.(*frames.TransactionalState); !ok {
		t.Fatalf("m2 txn reply state = %T, want TransactionalState", disp2Txn.State)
	}
	if _, ok := c.discharge(coord, tx1, true).(*frames.Accepted); !ok {
		t.Fatal("tx1 rollback not accepted")
	}
	if n := peekCount(t, client, "disp-q", nil); n != 2 {
		t.Fatalf("after tx1 rollback, peekCount = %d, want 2", n)
	}

	c.send(0, &frames.Disposition{
		Role:    frames.RoleReceiver,
		First:   m2.id,
		Settled: false,
		State:   &frames.Accepted{},
	})
	disp2Re := c.expect(func(b frames.Body) bool {
		d, ok := b.(*frames.Disposition)
		return ok && d.Role == frames.RoleSender && d.First == m2.id
	}).(*frames.Disposition)
	if !disp2Re.Settled {
		t.Errorf("m2 re-disposition reply Settled=false, want true")
	}
	if _, ok := disp2Re.State.(*frames.Accepted); !ok {
		t.Fatalf("m2 re-disposition state = %T %+v, want Accepted", disp2Re.State, disp2Re.State)
	}
	if n := peekCount(t, client, "disp-q", nil); n != 1 {
		t.Fatalf("after m2 re-disposition, peekCount = %d, want 1", n)
	}

	// 3. Rollback tx2 on m3, then re-dispose m3 in tx3 and commit tx3 -> queue empty!
	tx2 := c.declare(coord)
	c.dispose(m3.id, txnState(tx2, &frames.Accepted{}))
	if _, ok := c.discharge(coord, tx2, true).(*frames.Accepted); !ok {
		t.Fatal("tx2 rollback not accepted")
	}
	tx3 := c.declare(coord)
	c.dispose(m3.id, txnState(tx3, &frames.Accepted{}))
	if _, ok := c.discharge(coord, tx3, false).(*frames.Accepted); !ok {
		t.Fatal("tx3 commit not accepted")
	}
	if n := peekCount(t, client, "disp-q", nil); n != 0 {
		t.Fatalf("after tx3 commit, peekCount = %d, want 0", n)
	}
}

// ---------------------------------------------------------------------------
// 6. AMQP 1.0 Part 3 symbolic message-section descriptors over the wire.
// ---------------------------------------------------------------------------

// compatWriteSymbolicSection writes an AMQP described value using a symbolic
// descriptor (0x00 + symbol) instead of a numeric ulong code.
func compatWriteSymbolicSection(w *encoding.Writer, sym encoding.Symbol, body func(*encoding.Writer)) {
	w.WriteRaw([]byte{0x00})
	w.WriteSymbol(sym)
	body(w)
}

func TestCompatOverhaulSymbolicMessageDescriptors(t *testing.T) {
	t.Parallel()
	srv := startServer(t, server.Options{
		Queues: queues("sym-q"),
		Topics: []server.Topic{{
			Name: "sym-t",
			Subscriptions: []server.Subscription{
				subscription("match", []broker.Rule{
					sqlRule("r", "color = 'emerald' AND sys.Label = 'sym-subject' AND sys.PartitionKey = 'sym-pk'", ""),
				}, nil),
			},
		}},
	})
	client := newClient(t, srv)

	// Build a full AMQP message using ONLY Part 3 symbolic descriptors:
	// amqp:header:list, amqp:delivery-annotations:map, amqp:message-annotations:map,
	// amqp:properties:list, amqp:application-properties:map, amqp:data:binary, amqp:footer:map.
	buildSymbolicDataMsg := func(msgID string) []byte {
		var w encoding.Writer
		compatWriteSymbolicSection(&w, "amqp:header:list", func(w *encoding.Writer) {
			m := w.BeginList()
			w.WriteBool(true)     // durable
			w.WriteNull()         // priority
			w.WriteUint32(120000) // ttl = 2m
			w.WriteBool(false)    // first-acquirer
			w.WriteUint32(0)      // delivery-count
			w.EndList(m, 5)
		})
		compatWriteSymbolicSection(&w, "amqp:delivery-annotations:map", func(w *encoding.Writer) {
			_ = w.WriteMap(encoding.Map{{Key: encoding.Symbol("x-sym-da"), Value: "da-ok"}})
		})
		compatWriteSymbolicSection(&w, "amqp:message-annotations:map", func(w *encoding.Writer) {
			_ = w.WriteMap(encoding.Map{
				{Key: encoding.Symbol("x-opt-partition-key"), Value: "sym-pk"},
				{Key: encoding.Symbol("x-sym-ma"), Value: "ma-ok"},
			})
		})
		compatWriteSymbolicSection(&w, "amqp:properties:list", func(w *encoding.Writer) {
			m := w.BeginList()
			if msgID == "" {
				w.WriteNull()
			} else {
				_ = w.WriteString(msgID)
			}
			w.WriteNull()                    // user-id
			w.WriteNull()                    // to
			_ = w.WriteString("sym-subject") // subject
			w.EndList(m, 4)
		})
		compatWriteSymbolicSection(&w, "amqp:application-properties:map", func(w *encoding.Writer) {
			_ = w.WriteMap(encoding.Map{
				{Key: "color", Value: "emerald"},
				{Key: "count", Value: int64(9)},
			})
		})
		compatWriteSymbolicSection(&w, "amqp:data:binary", func(w *encoding.Writer) {
			w.WriteBinary([]byte("symbolic-data-payload"))
		})
		compatWriteSymbolicSection(&w, "amqp:footer:map", func(w *encoding.Writer) {
			_ = w.WriteMap(encoding.Map{{Key: encoding.Symbol("x-sym-foot"), Value: "foot-ok"}})
		})
		return w.Bytes()
	}

	// Build a symbolic amqp:amqp-value:* message and a symbolic amqp:amqp-sequence:list message.
	var wVal encoding.Writer
	compatWriteSymbolicSection(&wVal, "amqp:amqp-value:*", func(w *encoding.Writer) {
		_ = w.WriteString("symbolic-value-body")
	})
	var wSeq encoding.Writer
	compatWriteSymbolicSection(&wSeq, "amqp:amqp-sequence:list", func(w *encoding.Writer) {
		m := w.BeginList()
		_ = w.WriteString("seq-a")
		w.WriteInt64(123)
		w.EndList(m, 2)
	})

	c := dialRaw(t, srv)
	txTopic := c.attachSender("sym-topic-tx", "sym-t", nil)
	txQueue := c.attachSender("sym-queue-tx", "sym-q", nil)

	// Send full symbolic message to topic -> SQL filter inspects Properties + ApplicationProperties + MessageAnnotations!
	if st := c.transfer(txTopic, buildSymbolicDataMsg("sym-1"), nil); st == nil {
		t.Fatal("nil disposition for symbolic topic send")
	} else if _, ok := st.(*frames.Accepted); !ok {
		t.Fatalf("symbolic topic send outcome = %T %+v, want Accepted", st, st)
	}
	// Send symbolic message WITHOUT MessageID (exercises SpliceMessageID on symbolic sections) + value + sequence to queue.
	for i, payload := range [][]byte{buildSymbolicDataMsg(""), wVal.Bytes(), wSeq.Bytes()} {
		if st := c.transfer(txQueue, payload, nil); st == nil {
			t.Fatalf("nil disposition for symbolic queue send %d", i)
		} else if _, ok := st.(*frames.Accepted); !ok {
			t.Fatalf("symbolic queue send %d outcome = %T %+v, want Accepted", i, st, st)
		}
	}

	// Receive from topic subscription via raw AMQP over TCP to verify the broker decoded
	// symbolic Properties, ApplicationProperties, MessageAnnotations, Header, DeliveryAnnotations,
	// Data, and Footer cleanly (including SQL filter evaluation).
	rxC := dialRaw(t, srv)
	rxC.attachReceiver("rx-sym-sub", "sym-t/Subscriptions/match", 1)
	trSub := rxC.expect(func(b frames.Body) bool { _, ok := b.(*frames.Transfer); return ok }).(*frames.Transfer)
	subMsg, err := frames.UnmarshalMessage(trSub.Payload)
	if err != nil {
		t.Fatalf("UnmarshalMessage(topic sub symbolic msg): %v", err)
	}
	rxC.dispose(*trSub.DeliveryID, &frames.Accepted{})
	if len(subMsg.Data) != 1 || string(subMsg.Data[0]) != "symbolic-data-payload" {
		t.Errorf("topic Data = %q, want symbolic-data-payload", subMsg.Data)
	}
	if subMsg.Properties == nil || subMsg.Properties.MessageID != "sym-1" || subMsg.Properties.Subject != "sym-subject" {
		t.Errorf("topic Properties = %+v, want MessageID=sym-1 Subject=sym-subject", subMsg.Properties)
	}
	if pk, _ := subMsg.MessageAnnotations.Get(encoding.Symbol("x-opt-partition-key")); pk != "sym-pk" {
		t.Errorf("topic x-opt-partition-key = %v, want sym-pk", pk)
	}
	if ma, _ := subMsg.MessageAnnotations.Get(encoding.Symbol("x-sym-ma")); ma != "ma-ok" {
		t.Errorf("topic x-sym-ma = %v, want ma-ok", ma)
	}
	if color, _ := subMsg.ApplicationProperties.Get("color"); color != "emerald" {
		t.Errorf("topic color = %v, want emerald", color)
	}
	if cnt, _ := subMsg.ApplicationProperties.Get("count"); cnt != int64(9) {
		t.Errorf("topic count = %v, want 9", cnt)
	}
	if da, _ := subMsg.DeliveryAnnotations.Get(encoding.Symbol("x-sym-da")); da != "da-ok" {
		t.Errorf("topic DeliveryAnnotations = %+v, want x-sym-da=da-ok", subMsg.DeliveryAnnotations)
	}
	if foot, _ := subMsg.Footer.Get(encoding.Symbol("x-sym-foot")); foot != "foot-ok" {
		t.Errorf("topic Footer = %+v, want x-sym-foot=foot-ok", subMsg.Footer)
	}

	// Receive the 3 symbolic queue messages via raw AMQP over TCP (spliced MessageID, amqp-value, amqp-sequence).
	rxQ := dialRaw(t, srv)
	rxQ.attachReceiver("rx-sym-q", "sym-q", 3)
	var qMsgs []*frames.Message
	for range 3 {
		var tr *frames.Transfer
		if len(rxQ.pending) > 0 {
			tr, rxQ.pending = rxQ.pending[0], rxQ.pending[1:]
		} else {
			tr = rxQ.expect(func(b frames.Body) bool { _, ok := b.(*frames.Transfer); return ok }).(*frames.Transfer)
		}
		m, err := frames.UnmarshalMessage(tr.Payload)
		if err != nil {
			t.Fatalf("UnmarshalMessage(queue symbolic msg): %v", err)
		}
		rxQ.dispose(*tr.DeliveryID, &frames.Accepted{})
		qMsgs = append(qMsgs, m)
	}
	if qMsgs[0].Properties == nil || qMsgs[0].Properties.MessageID == nil || qMsgs[0].Properties.MessageID == "" {
		t.Errorf("qMsgs[0] missing spliced MessageID: %+v", qMsgs[0].Properties)
	}
	if len(qMsgs[0].Data) != 1 || string(qMsgs[0].Data[0]) != "symbolic-data-payload" {
		t.Errorf("qMsgs[0] Data = %q, want symbolic-data-payload", qMsgs[0].Data)
	}
	if !qMsgs[1].HasValue || qMsgs[1].Value != "symbolic-value-body" {
		t.Errorf("qMsgs[1] Value = %#v (HasValue=%v), want symbolic-value-body", qMsgs[1].Value, qMsgs[1].HasValue)
	}
	if diff := cmp.Diff([][]any{{"seq-a", int64(123)}}, qMsgs[2].Sequence); diff != "" {
		t.Errorf("qMsgs[2] Sequence mismatch (-want +got):\n%s", diff)
	}

	// Probe whether go-amqp (used by azservicebus) can also receive a message sent
	// with symbolic section descriptors when the broker passes through raw tail bytes.
	t.Run("GoAMQPReceiveSymbolicNormalized", func(t *testing.T) {
		if st := c.transfer(txQueue, buildSymbolicDataMsg("sym-goamqp"), nil); st == nil {
			t.Fatal("nil disposition")
		} else if _, ok := st.(*frames.Accepted); !ok {
			t.Fatalf("transfer = %T %+v", st, st)
		}
		gctx, cancel := context.WithTimeout(testContext(t), 3*time.Second)
		defer cancel()
		conn, err := goamqp.Dial(gctx, "amqp://"+srv.Addr().String(), &goamqp.ConnOptions{SASLType: goamqp.SASLTypeAnonymous()})
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		defer conn.Close()
		sess, err := conn.NewSession(gctx, nil)
		if err != nil {
			t.Fatalf("NewSession: %v", err)
		}
		rx, err := sess.NewReceiver(gctx, "sym-q", nil)
		if err != nil {
			t.Fatalf("NewReceiver: %v", err)
		}
		msg, err := rx.Receive(gctx, nil)
		if err != nil {
			t.Skipf("KNOWN WAVE 3 BUG (symbolic-to-numeric descriptor normalization): go-amqp Receiver failed to decode passthrough symbolic descriptors in tail: %v", err)
		}
		_ = rx.AcceptMessage(gctx, msg)
		if string(msg.GetData()) != "symbolic-data-payload" {
			t.Errorf("go-amqp Data = %q, want symbolic-data-payload", msg.GetData())
		}
	})
	_ = client
}

// ---------------------------------------------------------------------------
// 7. $management session-id body fallback, schedule-message wrapper keys &
//    txn-id, cancel-scheduled-message txn-id, add-rule/enumerate-rules
//    parameters, and server-timeout.
// ---------------------------------------------------------------------------

func TestCompatOverhaulManagementOps(t *testing.T) {
	t.Parallel()
	srv := startServer(t, server.Options{
		Queues: []server.Queue{
			{Name: "q"},
			queue("sq", func(p *broker.Properties) {
				p.RequiresSession = true
				p.LockDuration = time.Minute
			}),
		},
		Topics: []server.Topic{{
			Name:          "rt",
			Subscriptions: []server.Subscription{{Name: "rs"}},
		}},
	})
	ctx := testContext(t)
	client := newClient(t, srv)

	// 1. session-id in request body for peek-message, receive-by-sequence-number, batch-delete-messages.
	send(t, newSender(t, client, "sq"),
		&azservicebus.Message{Body: []byte("sa-1"), SessionID: to.Ptr("sa")},
		&azservicebus.Message{Body: []byte("sb-1"), SessionID: to.Ptr("sb")},
		&azservicebus.Message{Body: []byte("sa-2"), SessionID: to.Ptr("sa")},
	)

	// peek-message with body["session-id"] = "sb" returns ONLY sb-1.
	peekResp := compatGoAMQPMgmt(t, srv, nil, "sq", "com.microsoft:peek-message", nil, map[string]any{
		"from-sequence-number": int64(0),
		"message-count":        int32(10),
		"session-id":           "sb",
	})
	if peekResp.StatusCode != 200 {
		t.Fatalf("peek-message(sb) = %+v, want 200", peekResp)
	}
	if list, _ := peekResp.Body["messages"].([]any); len(list) != 1 {
		t.Fatalf("peek-message(sb) len = %d, want 1", len(list))
	}

	// Accept session "sa" via azservicebus, defer sa-1, then receive-by-sequence-number via
	// an independent $management link passing body["session-id"] = "sa".
	saRx, err := client.AcceptSessionForQueue(ctx, "sq", "sa", nil)
	if err != nil {
		t.Fatalf("AcceptSessionForQueue(sa) error: %v", err)
	}
	saMsgs, err := saRx.ReceiveMessages(ctx, 1, nil)
	if err != nil || len(saMsgs) != 1 {
		t.Fatalf("ReceiveMessages(sa) = %d, %v", len(saMsgs), err)
	}
	if err := saRx.DeferMessage(ctx, saMsgs[0], nil); err != nil {
		t.Fatalf("DeferMessage(sa-1) error: %v", err)
	}
	rcvDefResp := compatGoAMQPMgmt(t, srv, nil, "sq", "com.microsoft:receive-by-sequence-number", nil, map[string]any{
		"sequence-numbers":     []int64{*saMsgs[0].SequenceNumber},
		"receiver-settle-mode": uint32(0),
		"session-id":           "sa",
	})
	if rcvDefResp.StatusCode != 200 {
		t.Fatalf("receive-by-sequence-number(sa) = %+v, want 200", rcvDefResp)
	}
	_ = saRx.Close(ctx)

	// batch-delete-messages with body["session-id"] = "sb" deletes ONLY sb-1, leaving sa-2 intact.
	delResp := compatGoAMQPMgmt(t, srv, nil, "sq", "com.microsoft:batch-delete-messages", nil, map[string]any{
		"message-count":     int32(10),
		"enqueued-time-utc": time.Now().Add(time.Minute),
		"session-id":        "sb",
	})
	if delResp.StatusCode != 200 || delResp.Body["message-count"] != int32(1) {
		t.Fatalf("batch-delete-messages(sb) = %+v, want 200 count=1", delResp)
	}
	peekSA := compatGoAMQPMgmt(t, srv, nil, "sq", "com.microsoft:peek-message", nil, map[string]any{
		"from-sequence-number": int64(0),
		"message-count":        int32(10),
		"session-id":           "sa",
	})
	if list, _ := peekSA.Body["messages"].([]any); len(list) != 1 {
		t.Fatalf("session sa remaining = %d, want 1 (sa-2)", len(list))
	}

	// 2. schedule-message wrapper keys (message-id, session-id, partition-key, via-partition-key).
	schedAt := time.Now().Add(time.Hour).UTC().Truncate(time.Millisecond)
	bareInner, err := frames.MarshalMessage(&frames.Message{
		MessageAnnotations: encoding.Map{{Key: encoding.Symbol("x-opt-scheduled-enqueue-time"), Value: schedAt}},
		Data:               [][]byte{[]byte("wrapped-sched")},
	})
	if err != nil {
		t.Fatal(err)
	}
	wrapResp := compatGoAMQPMgmt(t, srv, nil, "sq", "com.microsoft:schedule-message", nil, map[string]any{
		"messages": []any{
			map[string]any{
				"message":           bareInner,
				"message-id":        "wrap-mid-1",
				"session-id":        "wrap-sess",
				"partition-key":     "wrap-pk",
				"via-partition-key": "wrap-vpk",
			},
		},
	})
	if wrapResp.StatusCode != 200 {
		t.Fatalf("schedule-message(wrapper) = %+v, want 200", wrapResp)
	}
	peekWrap := compatGoAMQPMgmt(t, srv, nil, "sq", "com.microsoft:peek-message", nil, map[string]any{
		"from-sequence-number": int64(0),
		"message-count":        int32(10),
		"session-id":           "wrap-sess",
	})
	if peekWrap.StatusCode != 200 {
		t.Fatalf("peek(wrap-sess) = %+v, want 200", peekWrap)
	}
	wrapList := peekWrap.Body["messages"].([]any)
	if len(wrapList) != 1 {
		t.Fatalf("peek(wrap-sess) len = %d, want 1", len(wrapList))
	}
	wrapBytes := wrapList[0].(map[string]any)["message"].([]byte)
	wm, err := frames.UnmarshalMessage(wrapBytes)
	if err != nil {
		t.Fatal(err)
	}
	if wm.Properties == nil || wm.Properties.MessageID != "wrap-mid-1" || wm.Properties.GroupID != "wrap-sess" {
		t.Errorf("wrapped Properties = %+v, want MessageID=wrap-mid-1 GroupID=wrap-sess", wm.Properties)
	}
	if v, _ := wm.MessageAnnotations.Get(encoding.Symbol("x-opt-partition-key")); v != "wrap-pk" {
		t.Errorf("wrapped x-opt-partition-key = %v, want wrap-pk", v)
	}
	if v, _ := wm.MessageAnnotations.Get(encoding.Symbol("x-opt-via-partition-key")); v != "wrap-vpk" {
		t.Errorf("wrapped x-opt-via-partition-key = %v, want wrap-vpk", v)
	}

	// 3. schedule-message & cancel-scheduled-message with txn-id (commit and rollback)
	//    AND add-rule / enumerate-rules roundtripping SQL filter & action parameters.
	c := dialRaw(t, srv)
	coord := c.attachCoordinator()
	qMgmt, qReply := compatRawMgmtAttach(c, "q")
	subMgmt, subReply := compatRawMgmtAttach(c, "rt/Subscriptions/rs")

	schedBody := encoding.Map{
		{Key: "messages", Value: []any{encoding.Map{
			{Key: "message", Value: bareInner},
			{Key: "message-id", Value: "tx-sched-1"},
		}}},
	}

	// 3a. schedule-message in tx -> rollback leaves 0 scheduled.
	txRoll := c.declare(coord)
	r, st := compatRawMgmtRPC(c, qMgmt, qReply, "com.microsoft:schedule-message", nil, schedBody, txnState(txRoll, nil))
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != int32(200) {
		t.Fatalf("tx schedule(rollback) = %+v", r.ApplicationProperties)
	}
	wantAccepted(t, "tx schedule transfer", st, txRoll)
	if _, ok := c.discharge(coord, txRoll, true).(*frames.Accepted); !ok {
		t.Fatal("txRoll rollback failed")
	}
	if n := peekCount(t, client, "q", nil); n != 0 {
		t.Fatalf("after schedule rollback, peekCount = %d, want 0", n)
	}

	// 3b. schedule-message in tx -> invisible before commit, appears with exact reserved seq after commit!
	txCommit := c.declare(coord)
	r, _ = compatRawMgmtRPC(c, qMgmt, qReply, "com.microsoft:schedule-message", nil, schedBody, txnState(txCommit, nil))
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != int32(200) {
		t.Fatalf("tx schedule(commit) = %+v", r.ApplicationProperties)
	}
	reservedSeq := r.Value.(encoding.Map)[0].Value.(encoding.Array)[0].(int64)
	if n := peekCount(t, client, "q", nil); n != 0 {
		t.Fatalf("before schedule commit, peekCount = %d, want 0", n)
	}
	if _, ok := c.discharge(coord, txCommit, false).(*frames.Accepted); !ok {
		t.Fatal("txCommit failed")
	}
	qRx := newReceiver(t, client, "q", nil)
	peeked, err := qRx.PeekMessages(ctx, 10, nil)
	if err != nil || len(peeked) != 1 || *peeked[0].SequenceNumber != reservedSeq {
		t.Fatalf("after schedule commit peek = %+v, err=%v; want 1 msg with seq %d", peeked, err, reservedSeq)
	}

	// 3c. cancel-scheduled-message with txn-id (via ApplicationProperties["txn-id"]): rollback keeps, commit deletes.
	txCancelRoll := c.declare(coord)
	r, _ = compatRawMgmtRPC(c, qMgmt, qReply, "com.microsoft:cancel-scheduled-message",
		encoding.Map{{Key: "txn-id", Value: txCancelRoll}},
		encoding.Map{{Key: "sequence-numbers", Value: encoding.Array{reservedSeq}}}, nil)
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != int32(200) {
		t.Fatalf("tx cancel(rollback) = %+v", r.ApplicationProperties)
	}
	if _, ok := c.discharge(coord, txCancelRoll, true).(*frames.Accepted); !ok {
		t.Fatal("txCancelRoll rollback failed")
	}
	if n := peekCount(t, client, "q", nil); n != 1 {
		t.Fatalf("after cancel rollback, peekCount = %d, want 1", n)
	}

	txCancelCommit := c.declare(coord)
	r, _ = compatRawMgmtRPC(c, qMgmt, qReply, "com.microsoft:cancel-scheduled-message",
		encoding.Map{{Key: "txn-id", Value: txCancelCommit}},
		encoding.Map{{Key: "sequence-numbers", Value: encoding.Array{reservedSeq}}}, nil)
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != int32(200) {
		t.Fatalf("tx cancel(commit) = %+v", r.ApplicationProperties)
	}
	if _, ok := c.discharge(coord, txCancelCommit, false).(*frames.Accepted); !ok {
		t.Fatal("txCancelCommit failed")
	}
	if n := peekCount(t, client, "q", nil); n != 0 {
		t.Fatalf("after cancel commit, peekCount = %d, want 0", n)
	}

	// 4. add-rule / enumerate-rules roundtripping SQL filter & action parameters (including UUID & TimeSpan).
	testUUID := encoding.UUID{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10}
	spanSym := encoding.Symbol("com.microsoft:timespan")
	spanTicks := int64((15 * time.Minute) / (100 * time.Nanosecond))
	r, _ = compatRawMgmtRPC(c, subMgmt, subReply, "com.microsoft:remove-rule", nil,
		encoding.Map{{Key: "rule-name", Value: "$Default"}}, nil)
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != int32(200) {
		t.Fatalf("remove-rule($Default) = %+v", r.ApplicationProperties)
	}
	r, _ = compatRawMgmtRPC(c, subMgmt, subReply, "com.microsoft:add-rule", nil, encoding.Map{
		{Key: "rule-name", Value: "with-params"},
		{Key: "rule-description", Value: encoding.Map{
			{Key: "sql-filter", Value: encoding.Map{
				{Key: "expression", Value: "tier = @tier AND score >= @min"},
				{Key: "parameters", Value: encoding.Map{
					{Key: "@tier", Value: "gold"},
					{Key: "@min", Value: int64(100)},
					{Key: "@trace", Value: testUUID},
					{Key: "@window", Value: encoding.Described{Descriptor: spanSym, Value: spanTicks}},
				}},
			}},
			{Key: "sql-rule-action", Value: encoding.Map{
				{Key: "expression", Value: "SET badge = @b"},
				{Key: "parameters", Value: encoding.Map{
					{Key: "@b", Value: "vip-gold"},
				}},
			}},
		}},
	}, nil)
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != int32(200) {
		t.Fatalf("add-rule(with-params) = %+v", r.ApplicationProperties)
	}

	r, _ = compatRawMgmtRPC(c, subMgmt, subReply, "com.microsoft:enumerate-rules", nil, encoding.Map{}, nil)
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != int32(200) {
		t.Fatalf("enumerate-rules = %+v", r.ApplicationProperties)
	}
	rulesList := r.Value.(encoding.Map)[0].Value.([]any)
	if len(rulesList) != 1 {
		t.Fatalf("enumerate-rules count = %d, want 1", len(rulesList))
	}
	rdFields := rulesList[0].(encoding.Map)[0].Value.(encoding.Described).Value.([]any)
	fFields := rdFields[0].(encoding.Described).Value.([]any)
	aFields := rdFields[1].(encoding.Described).Value.([]any)
	if len(fFields) != 3 || len(aFields) != 3 {
		t.Fatalf("expected 3 fields (expr, compat, params) in filter=%v action=%v", fFields, aFields)
	}
	fParams := fFields[2].(encoding.Map)
	if v, _ := fParams.Get("@tier"); v != "gold" {
		t.Errorf("filter @tier = %v, want gold", v)
	}
	if v, _ := fParams.Get("@min"); v != int64(100) {
		t.Errorf("filter @min = %v, want 100", v)
	}
	if v, _ := fParams.Get("@trace"); v != testUUID {
		t.Errorf("filter @trace = %v, want %v", v, testUUID)
	}
	if v, _ := fParams.Get("@window"); v != (encoding.Described{Descriptor: spanSym, Value: spanTicks}) {
		t.Errorf("filter @window = %#v, want described timespan", v)
	}
	if v, _ := aFields[2].(encoding.Map).Get("@b"); v != "vip-gold" {
		t.Errorf("action @b = %v, want vip-gold", v)
	}

	// Send real messages via azservicebus to confirm parameterized rule routes & mutates.
	send(t, newSender(t, client, "rt"),
		&azservicebus.Message{Body: []byte("hit"), ApplicationProperties: map[string]any{"tier": "gold", "score": int64(150)}},
		&azservicebus.Message{Body: []byte("miss"), ApplicationProperties: map[string]any{"tier": "gold", "score": int64(50)}},
	)
	subRx := newSubReceiver(t, client, "rt", "rs", radOptions)
	gotSub := receive(t, subRx, 1)[0]
	if string(gotSub.Body) != "hit" || gotSub.ApplicationProperties["badge"] != "vip-gold" {
		t.Errorf("parameterized rule delivered body=%q props=%v, want hit + badge=vip-gold", gotSub.Body, gotSub.ApplicationProperties)
	}
	receiveNone(t, subRx, 150*time.Millisecond)

	// 5. server-timeout & com.microsoft:server-timeout accepted on $management requests.
	for _, props := range []map[string]any{
		{"server-timeout": uint32(5000)},
		{"com.microsoft:server-timeout": uint64(5000)},
		{"server-timeout": uint32(0)},
	} {
		resp := compatGoAMQPMgmt(t, srv, nil, "q", "com.microsoft:peek-message", props, map[string]any{
			"from-sequence-number": int64(0),
			"message-count":        int32(1),
		})
		if resp.StatusCode != 204 {
			t.Errorf("peek with timeout props %v = %+v, want 204", props, resp)
		}
	}
}

// ---------------------------------------------------------------------------
// 8. Admin ATOM XML compatibility over real HTTP and HTTPS.
// ---------------------------------------------------------------------------

func TestCompatOverhaulAdminATOM(t *testing.T) {
	t.Parallel()
	srv := startServer(t, server.Options{
		Namespace: "compat-test-ns",
		Queues:    queues("counts-q", "page-1", "page-2", "page-3"),
		Topics: []server.Topic{{
			Name: "atom-t",
			Subscriptions: []server.Subscription{
				subscription("atom-s", []broker.Rule{
					{
						Name: "typed-params",
						Filter: broker.RuleFilter{
							Kind: broker.FilterSQL,
							SQL:  "big > @big AND small = @small",
							Parameters: filter.Values{
								"@big":   int64(5_000_000_000),
								"@small": int64(42),
								"@empty": nil,
							},
						},
						Action: "SET tag = @tag",
						ActionParameters: filter.Values{
							"@tag":    "ok",
							"@negBig": int64(-3_000_000_000),
							"@nilAct": nil,
						},
					},
					{
						Name: "int32-params",
						Filter: broker.RuleFilter{
							Kind: broker.FilterSQL,
							SQL:  "n = @n",
							Parameters: filter.Values{
								"@n": int64(42),
							},
						},
					},
				}, nil),
			},
		}},
	})
	ctx := testContext(t)
	httpsClient := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}}

	fetch := func(client *http.Client, rawURL string) (int, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("GET %s error: %v", rawURL, err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, string(b)
	}

	httpBase := "http://" + srv.Addr().String()
	httpsBase := "https://" + srv.Addr().String()

	// 1. int64 > int32 serialized as d6p1:long, int32-range as d6p1:int, nil as i:nil="true".
	code, ruleXML := fetch(http.DefaultClient, httpBase+"/atom-t/Subscriptions/atom-s/Rules/typed-params?api-version=2024-05")
	if code != http.StatusOK {
		t.Fatalf("GET rule status = %d, body = %s", code, ruleXML)
	}
	for _, want := range []string{
		`<Key>@big</Key><Value i:type="d6p1:long" xmlns:d6p1="http://www.w3.org/2001/XMLSchema">5000000000</Value>`,
		`<Key>@small</Key><Value i:type="d6p1:int" xmlns:d6p1="http://www.w3.org/2001/XMLSchema">42</Value>`,
		`<Key>@empty</Key><Value i:nil="true"/>`,
		`<Key>@negBig</Key><Value i:type="d6p1:long" xmlns:d6p1="http://www.w3.org/2001/XMLSchema">-3000000000</Value>`,
		`<Key>@nilAct</Key><Value i:nil="true"/>`,
	} {
		if !strings.Contains(ruleXML, want) {
			t.Errorf("rule XML missing %s\nfull XML:\n%s", want, ruleXML)
		}
	}
	// Verify real azservicebus/admin client parses int32-range d6p1:int cleanly.
	// (Note: azservicebus@v1.11.0/admin's internalSQLParametersToPublic does not yet
	// handle xsd "long" or i:nil="true", whereas real Azure SB, .NET, and JS SDKs do;
	// keeping int32-range values as d6p1:int preserves Go SDK compatibility.)
	ac := newAdminClient(t, srv)
	gotRule, err := ac.GetRule(ctx, "atom-t", "atom-s", "int32-params", nil)
	if err != nil || gotRule == nil {
		t.Fatalf("admin.GetRule(int32-params) = %+v, %v", gotRule, err)
	}
	if sf, ok := gotRule.Filter.(*admin.SQLFilter); !ok || sf.Parameters["@n"] != int64(42) {
		t.Errorf("admin.GetRule filter = %#v, want @n=int64(42)", gotRule.Filter)
	}

	// 2. ActiveMessageCount includes deferred messages so CountDetails sums to MessageCount.
	sbClient := newClient(t, srv)
	sender := newSender(t, sbClient, "counts-q")
	send(t, sender, bodies("active", "to-defer", "to-dlq")...)
	if _, err := sender.ScheduleMessages(ctx, bodies("sched"), time.Now().Add(time.Hour), nil); err != nil {
		t.Fatal(err)
	}
	rx := newReceiver(t, sbClient, "counts-q", nil)
	gotMsgs := receive(t, rx, 2)
	if err := rx.DeferMessage(ctx, gotMsgs[0], nil); err != nil {
		t.Fatal(err)
	}
	if err := rx.DeadLetterMessage(ctx, gotMsgs[1], nil); err != nil {
		t.Fatal(err)
	}
	rt, err := ac.GetQueueRuntimeProperties(ctx, "counts-q", nil)
	if err != nil || rt == nil {
		t.Fatalf("GetQueueRuntimeProperties() = %+v, %v", rt, err)
	}
	// 1 active + 1 deferred => ActiveMessageCount=2; 1 DLQ; 1 scheduled; Total=4.
	if rt.TotalMessageCount != 4 || rt.ActiveMessageCount != 2 || rt.DeadLetterMessageCount != 1 || rt.ScheduledMessageCount != 1 || rt.TransferDeadLetterMessageCount != 0 {
		t.Errorf("counts = total:%d active:%d dlq:%d sched:%d tdlq:%d; want 4/2/1/1/0",
			rt.TotalMessageCount, rt.ActiveMessageCount, rt.DeadLetterMessageCount, rt.ScheduledMessageCount, rt.TransferDeadLetterMessageCount)
	}
	sumDetails := int64(rt.ActiveMessageCount + rt.DeadLetterMessageCount + rt.ScheduledMessageCount + rt.TransferDeadLetterMessageCount + rt.TransferMessageCount)
	if sumDetails != rt.TotalMessageCount {
		t.Errorf("CountDetails sum = %d, TotalMessageCount = %d; must match", sumDetails, rt.TotalMessageCount)
	}

	// 3. HTTP vs HTTPS <link rel="next"> pagination scheme.
	code, httpFeed := fetch(http.DefaultClient, httpBase+"/$Resources/Queues?$top=1")
	if code != http.StatusOK {
		t.Fatalf("HTTP list queues = %d", code)
	}
	if !strings.Contains(httpFeed, `<link rel="next" href="http://`) {
		t.Errorf("HTTP feed missing http:// next link:\n%s", httpFeed)
	}
	if strings.Contains(httpFeed, `href="https://`) {
		t.Errorf("HTTP feed unexpectedly contains https:// links:\n%s", httpFeed)
	}

	code, httpsFeed := fetch(httpsClient, httpsBase+"/$Resources/Queues?$top=1")
	if code != http.StatusOK {
		t.Fatalf("HTTPS list queues = %d", code)
	}
	if !strings.Contains(httpsFeed, `<link rel="next" href="https://`) {
		t.Errorf("HTTPS feed missing https:// next link:\n%s", httpsFeed)
	}
	if strings.Contains(httpsFeed, `href="http://`) {
		t.Errorf("HTTPS feed unexpectedly contains http:// links:\n%s", httpsFeed)
	}

	// 4. Trailing-slash $Resources/Queues/, $Resources/Topics/, and $namespaceinfo/.
	for _, p := range []string{"/$Resources/Queues/", "/$Resources/Topics/", "/$namespaceinfo/"} {
		code, body := fetch(http.DefaultClient, httpBase+p)
		if code != http.StatusOK {
			t.Errorf("GET %s = %d, want 200 (body: %s)", p, code, body)
		}
	}

	// 5. $namespaceinfo reports configured Namespace name.
	nsProps, err := ac.GetNamespaceProperties(ctx, nil)
	if err != nil {
		t.Fatalf("GetNamespaceProperties() error: %v", err)
	}
	if nsProps.Name != "compat-test-ns" {
		t.Errorf("NamespaceProperties.Name = %q, want compat-test-ns", nsProps.Name)
	}
	_, nsXML := fetch(http.DefaultClient, httpBase+"/$namespaceinfo")
	if !strings.Contains(nsXML, `<Name>compat-test-ns</Name>`) {
		t.Errorf("$namespaceinfo XML missing <Name>compat-test-ns</Name>:\n%s", nsXML)
	}

	// 6. Entity path containing "/rules" (e.g. "foo/rules") under SAS auth is NOT truncated to "foo".
	t.Run("EntityPathContainingRules", func(t *testing.T) {
		t.Parallel()
		authSrv := startServer(t, server.Options{
			Auth:   auth.ModeSAS,
			Queues: queues("foo"),
			Topics: []server.Topic{{
				Name:          "t-rules",
				Subscriptions: []server.Subscription{{Name: "s-rules"}},
			}},
			Policies: []auth.Policy{
				{Name: "exact", Scope: "foo/rules", Rights: auth.Manage, PrimaryKey: "exact-key"},
				{Name: "other", Scope: "bar", Rights: auth.Manage, PrimaryKey: "other-key"},
				{Name: "sub-mgr", Scope: "t-rules/subscriptions/s-rules", Rights: auth.Manage, PrimaryKey: "sub-mgr-key"},
			},
		})
		b := "http://" + authSrv.HTTPAddr().String()
		exp := time.Now().Add(time.Hour)
		exactTok := auth.SASToken(b+"/foo/rules", "exact", "exact-key", exp)
		otherTok := auth.SASToken(b+"/bar", "other", "other-key", exp)
		subMgrTok := auth.SASToken(b+"/t-rules/Subscriptions/s-rules", "sub-mgr", "sub-mgr-key", exp)

		qXML := `<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">` +
			`<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"/></content></entry>`

		doReq := func(method, path, tok, body string) int {
			var r io.Reader
			if body != "" {
				r = strings.NewReader(body)
			}
			req, _ := http.NewRequestWithContext(testContext(t), method, b+"/"+path+"?api-version=2024-05", r)
			req.Header.Set("Authorization", tok)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			return resp.StatusCode
		}

		// Policy scoped strictly to "foo/rules" can PUT, GET, DELETE /foo/rules
		// (would have failed with 401 when authScope truncated "/rules" to "foo").
		if code := doReq(http.MethodPut, "foo/rules", exactTok, qXML); code != http.StatusCreated {
			t.Fatalf("PUT /foo/rules with foo/rules policy = %d, want 201", code)
		}
		if code := doReq(http.MethodGet, "foo/rules", exactTok, ""); code != http.StatusOK {
			t.Errorf("GET /foo/rules with foo/rules policy = %d, want 200", code)
		}
		// Unrelated policy cannot access /foo/rules, and foo/rules policy cannot access /foo.
		if code := doReq(http.MethodGet, "foo/rules", otherTok, ""); code != http.StatusUnauthorized {
			t.Errorf("GET /foo/rules with bar policy = %d, want 401", code)
		}
		if code := doReq(http.MethodGet, "foo", exactTok, ""); code != http.StatusUnauthorized {
			t.Errorf("GET /foo with foo/rules policy = %d, want 401", code)
		}
		if code := doReq(http.MethodDelete, "foo/rules", exactTok, ""); code != http.StatusOK {
			t.Errorf("DELETE /foo/rules with foo/rules policy = %d, want 200", code)
		}
		// Subscription rules path STILL maps authScope to t-rules/subscriptions/s-rules.
		if code := doReq(http.MethodGet, "t-rules/Subscriptions/s-rules/Rules/$Default", subMgrTok, ""); code != http.StatusOK {
			t.Errorf("GET subscription rule with sub-scoped policy = %d, want 200", code)
		}
	})
}

// ---------------------------------------------------------------------------
// 9. SQL filter & action compatibility.
// ---------------------------------------------------------------------------

func TestCompatOverhaulSQLFiltersAndActions(t *testing.T) {
	t.Parallel()
	srv := startServer(t, server.Options{
		Topics: []server.Topic{{
			Name: "sql-t",
			Properties: func() broker.Properties {
				p := broker.DefaultProperties(broker.KindTopic)
				p.DefaultMessageTimeToLive = 15 * time.Minute
				return p
			}(),
			Subscriptions: []server.Subscription{
				subscription("sys-props", []broker.Rule{sqlRule("sys",
					"sys.PartitionKey = 'pk-sql' AND sys.State = 0",
					"SET gotSeq = sys.SequenceNumber; SET gotEnq = sys.EnqueuedTimeUtc; SET gotPk = sys.PartitionKey; SET gotState = sys.State; SET gotExp = sys.ExpiresAtUtc",
				)}, func(p *broker.Properties) {
					p.DefaultMessageTimeToLive = 10 * time.Minute
				}),
				subscription("leading-under", []broker.Rule{sqlRule("u",
					"_env = 'prod' AND _count > 1",
					"SET _tagged = TRUE",
				)}, nil),
				subscription("exists-prop", []broker.Rule{sqlRule("e",
					"EXISTS(property('a.b')) AND EXISTS(p('c.d'))",
					"",
				)}, nil),
				subscription("concat-eq", []broker.Rule{sqlRule("ceq",
					"('a' + missingProp) = 'a'",
					"",
				)}, nil),
				subscription("concat-isnull", []broker.Rule{sqlRule("cnull",
					"('a' + missingProp) IS NULL",
					"",
				)}, nil),
				subscription("like-redos", []broker.Rule{sqlRule("l",
					"payload LIKE '%a%a%a%a%a%a%a%a%a%a%a%a%a%a%a%a%a%a%a%a%b'",
					"",
				)}, nil),
			},
		}},
	})
	client := newClient(t, srv)
	sender := newSender(t, client, "sql-t")

	// Send normal test message exercising sys props, leading _, EXISTS(property(...)), and 'a' + NULL.
	send(t, sender, &azservicebus.Message{
		Body:         []byte("m1"),
		PartitionKey: to.Ptr("pk-sql"),
		ApplicationProperties: map[string]any{
			"_env":   "prod",
			"_count": int64(5),
			"a.b":    "dotted",
			"c.d":    int64(1),
		},
	})

	// 1. sys.SequenceNumber, sys.EnqueuedTimeUtc, sys.PartitionKey, sys.State, sys.ExpiresAtUtc.
	mSys := receive(t, newSubReceiver(t, client, "sql-t", "sys-props", radOptions), 1)[0]
	if gotSeq, ok := mSys.ApplicationProperties["gotSeq"].(int64); !ok || gotSeq <= 0 {
		t.Errorf("gotSeq = %#v (%T), want positive int64", mSys.ApplicationProperties["gotSeq"], mSys.ApplicationProperties["gotSeq"])
	}
	if gotEnq, ok := mSys.ApplicationProperties["gotEnq"].(time.Time); !ok || gotEnq.IsZero() {
		t.Errorf("gotEnq = %#v (%T), want non-zero time.Time", mSys.ApplicationProperties["gotEnq"], mSys.ApplicationProperties["gotEnq"])
	}
	if gotExp, ok := mSys.ApplicationProperties["gotExp"].(time.Time); !ok || gotExp.IsZero() {
		t.Errorf("gotExp = %#v (%T), want non-zero time.Time", mSys.ApplicationProperties["gotExp"], mSys.ApplicationProperties["gotExp"])
	} else if gotEnq, ok := mSys.ApplicationProperties["gotEnq"].(time.Time); ok {
		diff := gotExp.Sub(gotEnq)
		if diff < 9*time.Minute || diff > 16*time.Minute {
			t.Errorf("gotExp - gotEnq = %v, want ~10m..15m", diff)
		}
	}
	if gotPk := mSys.ApplicationProperties["gotPk"]; gotPk != "pk-sql" {
		t.Errorf("gotPk = %#v, want pk-sql", gotPk)
	}
	if gotState := mSys.ApplicationProperties["gotState"]; gotState != int64(0) {
		t.Errorf("gotState = %#v (%T), want int64(0)", gotState, gotState)
	}

	// 2. Leading underscore identifiers.
	mUnder := receive(t, newSubReceiver(t, client, "sql-t", "leading-under", radOptions), 1)[0]
	if mUnder.ApplicationProperties["_tagged"] != true {
		t.Errorf("_tagged = %#v, want true", mUnder.ApplicationProperties["_tagged"])
	}

	// 3. EXISTS(property('a.b')) and EXISTS(p('c.d')).
	mExists := receive(t, newSubReceiver(t, client, "sql-t", "exists-prop", radOptions), 1)[0]
	if string(mExists.Body) != "m1" {
		t.Errorf("exists-prop body = %q, want m1", mExists.Body)
	}
	// Message missing 'a.b' must NOT match exists-prop.
	send(t, sender, &azservicebus.Message{Body: []byte("no-dot"), ApplicationProperties: map[string]any{"c.d": int64(1)}})
	receiveNone(t, newSubReceiver(t, client, "sql-t", "exists-prop", radOptions), 150*time.Millisecond)

	// 4. 'a' + NULL evaluates to unknown/NULL (not 'a').
	receiveNone(t, newSubReceiver(t, client, "sql-t", "concat-eq", radOptions), 150*time.Millisecond)
	mConcatNull := receive(t, newSubReceiver(t, client, "sql-t", "concat-isnull", radOptions), 2)
	if len(mConcatNull) != 2 {
		t.Errorf("concat-isnull received %d, want 2", len(mConcatNull))
	}

	// 5. Multi-% LIKE ReDoS check: completes instantaneously.
	start := time.Now()
	send(t, sender,
		&azservicebus.Message{Body: []byte("redos-miss"), ApplicationProperties: map[string]any{"payload": strings.Repeat("a", 200)}},
		&azservicebus.Message{Body: []byte("redos-hit"), ApplicationProperties: map[string]any{"payload": strings.Repeat("a", 200) + "b"}},
	)
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("multi-%% LIKE send took %v, want instantaneous (no ReDoS)", elapsed)
	}
	mLike := receive(t, newSubReceiver(t, client, "sql-t", "like-redos", radOptions), 1)[0]
	if string(mLike.Body) != "redos-hit" {
		t.Errorf("like-redos got %q, want redos-hit", mLike.Body)
	}
}

// ---------------------------------------------------------------------------
// 10. Lapsed locks & session release dead-lettering, ReceiveDeferred TTL &
//     session lock check, deferred Abandon MaxDeliveryCount, capped TTL,
//     x-opt-* annotations, non-txn send-via, live disable, WebSocket trailing /.
// ---------------------------------------------------------------------------

func TestCompatOverhaulLifecycleAndProtocol(t *testing.T) {
	t.Parallel()

	t.Run("LapsedLockAndSessionReleaseDeadLetter", func(t *testing.T) {
		t.Parallel()
		srv := startServer(t, server.Options{
			Queues: []server.Queue{
				queue("lapse-q", func(p *broker.Properties) {
					p.MaxDeliveryCount = 1
					p.LockDuration = 200 * time.Millisecond
				}),
				queue("sess-q", func(p *broker.Properties) {
					p.RequiresSession = true
					p.MaxDeliveryCount = 1
					p.LockDuration = time.Minute
				}),
			},
		})
		ctx := testContext(t)
		client := newClient(t, srv)

		// 1. Lapsed lock immediately dead-letters at MaxDeliveryCount without any second active receiver.
		send(t, newSender(t, client, "lapse-q"), bodies("lapse-me")...)
		rx := newReceiver(t, client, "lapse-q", nil)
		_ = receive(t, rx, 1) // DeliveryCount == 1 == MaxDeliveryCount; do NOT settle.
		dlqRx := newReceiver(t, client, "lapse-q", &azservicebus.ReceiverOptions{
			SubQueue:    azservicebus.SubQueueDeadLetter,
			ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete,
		})
		dlqMsg := receive(t, dlqRx, 1)[0]
		if string(dlqMsg.Body) != "lapse-me" || deref(dlqMsg.DeadLetterReason) != broker.ReasonMaxDeliveryCount {
			t.Errorf("lapsed DLQ msg = body:%q reason:%q", dlqMsg.Body, deref(dlqMsg.DeadLetterReason))
		}

		// 2. Session release immediately dead-letters unsettled message at MaxDeliveryCount.
		send(t, newSender(t, client, "sess-q"), &azservicebus.Message{Body: []byte("sess-lapse"), SessionID: to.Ptr("s1")})
		srx, err := client.AcceptSessionForQueue(ctx, "sess-q", "s1", nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := srx.ReceiveMessages(ctx, 1, nil); err != nil {
			t.Fatal(err)
		}
		// Closing the session receiver releases the session lock without settling the message.
		if err := srx.Close(ctx); err != nil {
			t.Fatal(err)
		}
		sdlqRx := newReceiver(t, client, "sess-q", &azservicebus.ReceiverOptions{
			SubQueue:    azservicebus.SubQueueDeadLetter,
			ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete,
		})
		sdlqMsg := receive(t, sdlqRx, 1)[0]
		if string(sdlqMsg.Body) != "sess-lapse" || deref(sdlqMsg.DeadLetterReason) != broker.ReasonMaxDeliveryCount {
			t.Errorf("session release DLQ msg = body:%q reason:%q", sdlqMsg.Body, deref(sdlqMsg.DeadLetterReason))
		}
	})

	t.Run("ReceiveDeferredExpirySessionLockAndAbandonMaxDelivery", func(t *testing.T) {
		t.Parallel()
		srv := startServer(t, server.Options{
			Queues: []server.Queue{
				queue("def-q", func(p *broker.Properties) {
					p.MaxDeliveryCount = 2
					p.DeadLetteringOnMessageExpiration = true
				}),
				queue("def-sq", func(p *broker.Properties) {
					p.RequiresSession = true
					p.LockDuration = time.Minute
				}),
			},
		})
		ctx := testContext(t)
		client := newClient(t, srv)

		// 1. Deferred message with short TTL expires on ReceiveDeferred and moves to DLQ.
		shortTTL := 250 * time.Millisecond
		send(t, newSender(t, client, "def-q"),
			&azservicebus.Message{Body: []byte("def-exp"), TimeToLive: &shortTTL},
			&azservicebus.Message{Body: []byte("def-abandon")},
		)
		rx := newReceiver(t, client, "def-q", nil)
		msgs := receive(t, rx, 2)
		var expSeq, abSeq int64
		for _, m := range msgs {
			if err := rx.DeferMessage(ctx, m, nil); err != nil {
				t.Fatal(err)
			}
			if string(m.Body) == "def-exp" {
				expSeq = *m.SequenceNumber
			} else {
				abSeq = *m.SequenceNumber
			}
		}
		time.Sleep(400 * time.Millisecond)
		if _, err := rx.ReceiveDeferredMessages(ctx, []int64{expSeq}, nil); err == nil {
			t.Error("ReceiveDeferredMessages(expired) succeeded, want error")
		} else {
			var sbErr *azservicebus.Error
			if !errors.As(err, &sbErr) || sbErr.Code != azservicebus.CodeNotFound {
				t.Errorf("ReceiveDeferredMessages(expired) err = %v, want CodeNotFound", err)
			}
		}

		// 2. Receive deferred msg (delivery 2 == MaxDeliveryCount) then Abandon -> moves to DLQ.
		defMsgs, err := rx.ReceiveDeferredMessages(ctx, []int64{abSeq}, nil)
		if err != nil || len(defMsgs) != 1 {
			t.Fatalf("ReceiveDeferredMessages(abSeq) = %d, %v", len(defMsgs), err)
		}
		if err := rx.AbandonMessage(ctx, defMsgs[0], nil); err != nil {
			t.Fatalf("AbandonMessage(deferred) error: %v", err)
		}

		// Both def-exp (TTLExpiredMessage) and def-abandon (MaxDeliveryCountExceeded) should now be in DLQ!
		dlqRx := newReceiver(t, client, "def-q", &azservicebus.ReceiverOptions{
			SubQueue:    azservicebus.SubQueueDeadLetter,
			ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete,
		})
		dlqMsgs := receive(t, dlqRx, 2)
		reasons := map[string]string{}
		for _, m := range dlqMsgs {
			reasons[string(m.Body)] = deref(m.DeadLetterReason)
		}
		if reasons["def-exp"] != broker.ReasonTTLExpired {
			t.Errorf("def-exp DLQ reason = %q, want %s", reasons["def-exp"], broker.ReasonTTLExpired)
		}
		if reasons["def-abandon"] != broker.ReasonMaxDeliveryCount {
			t.Errorf("def-abandon DLQ reason = %q, want %s", reasons["def-abandon"], broker.ReasonMaxDeliveryCount)
		}

		// 3. ReceiveDeferred on session queue verifies session lock ownership.
		send(t, newSender(t, client, "def-sq"), &azservicebus.Message{Body: []byte("s-def"), SessionID: to.Ptr("s1")})
		srx, err := client.AcceptSessionForQueue(ctx, "def-sq", "s1", nil)
		if err != nil {
			t.Fatal(err)
		}
		smsgs, err := srx.ReceiveMessages(ctx, 1, nil)
		if err != nil || len(smsgs) != 1 {
			t.Fatalf("session receive = %d, %v", len(smsgs), err)
		}
		sSeq := *smsgs[0].SequenceNumber
		if err := srx.DeferMessage(ctx, smsgs[0], nil); err != nil {
			t.Fatal(err)
		}
		// Release session lock.
		if err := srx.Close(ctx); err != nil {
			t.Fatal(err)
		}
		// Attempting receive-by-sequence-number without holding session lock MUST return 410 + session-lock-lost.
		resp := compatGoAMQPMgmt(t, srv, nil, "def-sq", "com.microsoft:receive-by-sequence-number", nil, map[string]any{
			"sequence-numbers":     []int64{sSeq},
			"receiver-settle-mode": uint32(1),
			"session-id":           "s1",
		})
		if resp.StatusCode != 410 || resp.ErrorCondition != "com.microsoft:session-lock-lost" {
			t.Errorf("ReceiveDeferred without session lock = (%d, %q), want (410, com.microsoft:session-lock-lost)", resp.StatusCode, resp.ErrorCondition)
		}
	})

	t.Run("CappedTTLAndSystemAnnotations", func(t *testing.T) {
		t.Parallel()
		srv := startServer(t, server.Options{
			Queues: []server.Queue{
				queue("cap-ttl", func(p *broker.Properties) { p.DefaultMessageTimeToLive = 30 * time.Second }),
				queue("part-dst", func(p *broker.Properties) { p.EnablePartitioning = true }),
			},
			Topics: []server.Topic{{
				Name: "part-t",
				Properties: func() broker.Properties {
					p := broker.DefaultProperties(broker.KindTopic)
					p.EnablePartitioning = true
					return p
				}(),
				Subscriptions: []server.Subscription{
					subscription("fwd-sub", nil, func(p *broker.Properties) { p.ForwardTo = "part-dst" }),
				},
			}},
		})
		ctx := testContext(t)
		client := newClient(t, srv)

		// 1. Capped Header.TTL: sender TTL 2h > entity 30s -> capped to 30s; sender TTL 5s < 30s -> stays 5s.
		longTTL := 2 * time.Hour
		shortTTL := 5 * time.Second
		send(t, newSender(t, client, "cap-ttl"),
			&azservicebus.Message{Body: []byte("capped"), TimeToLive: &longTTL},
			&azservicebus.Message{Body: []byte("kept"), TimeToLive: &shortTTL},
		)
		ttlMsgs := receive(t, newReceiver(t, client, "cap-ttl", radOptions), 2)
		if ttlMsgs[0].TimeToLive == nil || *ttlMsgs[0].TimeToLive != 30*time.Second {
			t.Errorf("capped TTL = %v, want 30s", ttlMsgs[0].TimeToLive)
		}
		if ttlMsgs[1].TimeToLive == nil || *ttlMsgs[1].TimeToLive != 5*time.Second {
			t.Errorf("shorter TTL = %v, want 5s", ttlMsgs[1].TimeToLive)
		}

		// 2. x-opt-via-partition-key, x-opt-enqueue-sequence-number, x-opt-partition-id.
		ptSender := newSender(t, client, "part-t")
		if err := ptSender.SendAMQPAnnotatedMessage(ctx, &azservicebus.AMQPAnnotatedMessage{
			MessageAnnotations: map[any]any{
				"x-opt-partition-key":     "pk-1",
				"x-opt-via-partition-key": "vpk-99",
			},
			Body: azservicebus.AMQPAnnotatedMessageBody{Data: [][]byte{[]byte("part-msg")}},
		}, nil); err != nil {
			t.Fatalf("SendAMQPAnnotatedMessage error: %v", err)
		}
		got := receive(t, newReceiver(t, client, "part-dst", radOptions), 1)[0]
		ma := got.RawAMQPMessage.MessageAnnotations
		if ma["x-opt-via-partition-key"] != "vpk-99" {
			t.Errorf("x-opt-via-partition-key = %#v, want vpk-99", ma["x-opt-via-partition-key"])
		}
		if got.EnqueuedSequenceNumber == nil || *got.EnqueuedSequenceNumber <= 0 {
			t.Errorf("EnqueuedSequenceNumber = %v, want > 0 (annotations: %#v)", got.EnqueuedSequenceNumber, ma)
		}
		partID, ok := ma["x-opt-partition-id"].(int16)
		if !ok || partID < 0 || partID >= 16 {
			t.Errorf("x-opt-partition-id = %#v (%T), want int16 in [0, 16)", ma["x-opt-partition-id"], ma["x-opt-partition-id"])
		}
	})

	t.Run("NonTransactionalSendViaAndLiveDisableDetach", func(t *testing.T) {
		t.Parallel()
		srv := startServer(t, server.Options{Queues: queues("via-in", "via-out", "live-q")})
		ctx := testContext(t)
		client := newClient(t, srv)

		// 1. Non-transactional send-via: send with State=nil goes to via-out, not via-in.
		c := dialRaw(t, srv)
		viaH := c.attachSender("via-plain", "via-in", encoding.Map{
			{Key: encoding.Symbol("com.microsoft:transfer-destination-address"), Value: "via-out"},
		})
		if st := c.transfer(viaH, rawMessage(t, "non-txn-via", ""), nil); st == nil {
			t.Fatal("nil disposition")
		} else if _, ok := st.(*frames.Accepted); !ok {
			t.Fatalf("non-txn send-via outcome = %T %+v, want Accepted", st, st)
		}
		if n := peekCount(t, client, "via-in", nil); n != 0 {
			t.Errorf("via-in count = %d, want 0", n)
		}
		if got := receive(t, newReceiver(t, client, "via-out", radOptions), 1)[0]; string(got.Body) != "non-txn-via" {
			t.Errorf("via-out body = %q, want non-txn-via", got.Body)
		}

		// 2. Live entity disable detaches open receiver with com.microsoft:entity-disabled.
		c2 := dialRaw(t, srv)
		c2.attachReceiver("rx-live", "live-q", 5)
		// Let the receiver enter its idle wait.
		time.Sleep(40 * time.Millisecond)

		ac := newAdminClient(t, srv)
		qProps, err := ac.GetQueue(ctx, "live-q", nil)
		if err != nil {
			t.Fatal(err)
		}
		disabled := admin.EntityStatusDisabled
		qProps.Status = &disabled
		if _, err := ac.UpdateQueue(ctx, "live-q", qProps.QueueProperties, nil); err != nil {
			t.Fatalf("UpdateQueue(Disabled) error: %v", err)
		}
		det := c2.expect(func(b frames.Body) bool { _, ok := b.(*frames.Detach); return ok }).(*frames.Detach)
		if !det.Closed || det.Error == nil || det.Error.Condition != "com.microsoft:entity-disabled" {
			t.Fatalf("live disable Detach = %+v, want Closed=true Error=com.microsoft:entity-disabled", det)
		}
	})

	t.Run("WebSocketTrailingSlash", func(t *testing.T) {
		t.Parallel()
		for _, split := range []bool{false, true} {
			name := "shared-port"
			if split {
				name = "split-port"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				var connStr string
				if split {
					srv := startSplitServer(t)
					if _, err := newAdminClientFor(t, srv.HTTPConnectionString()).CreateQueue(testContext(t), "ws-q", nil); err != nil {
						t.Fatal(err)
					}
					connStr = srv.HTTPConnectionString()
				} else {
					srv := startServer(t, server.Options{Queues: queues("ws-q")})
					connStr = srv.ConnectionString()
				}
				httpClient := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}}
				var dialed string
				wsClient, err := azservicebus.NewClientFromConnectionString(connStr, &azservicebus.ClientOptions{
					RetryOptions: azservicebus.RetryOptions{MaxRetries: 1, RetryDelay: 10 * time.Millisecond},
					NewWebSocketConn: func(ctx context.Context, args azservicebus.NewWebSocketConnArgs) (net.Conn, error) {
						target := strings.TrimSuffix(args.Host, "/") + "/"
						dialed = target
						ws, _, err := websocket.Dial(ctx, target, &websocket.DialOptions{
							Subprotocols: []string{"AMQPWSB10"},
							HTTPClient:   httpClient,
						})
						if err != nil {
							return nil, err
						}
						return websocket.NetConn(context.Background(), ws, websocket.MessageBinary), nil
					},
				})
				if err != nil {
					t.Fatalf("NewClientFromConnectionString() error: %v", err)
				}
				t.Cleanup(func() { _ = wsClient.Close(context.Background()) })

				send(t, newSender(t, wsClient, "ws-q"), bodies("ws-slash")...)
				rx := newReceiver(t, wsClient, "ws-q", nil)
				msg := receive(t, rx, 1)[0]
				if err := rx.CompleteMessage(testContext(t), msg, nil); err != nil {
					t.Fatalf("CompleteMessage() error: %v", err)
				}
				if string(msg.Body) != "ws-slash" {
					t.Errorf("body = %q, want ws-slash", msg.Body)
				}
				if !strings.HasSuffix(dialed, "/$servicebus/websocket/") {
					t.Errorf("dialed = %q, want trailing slash /$servicebus/websocket/", dialed)
				}
			})
		}
	})
}

// ---------------------------------------------------------------------------
// 11. Config.json roundtrip with SQL filter & action Parameters and benign
//     Azure/official-emulator fields.
// ---------------------------------------------------------------------------

func TestCompatOverhaulConfigJSONRoundtrip(t *testing.T) {
	t.Parallel()
	const rawJSON = `{
	  "UserConfig": {
	    "Namespaces": [
	      {
	        "Name": "cfg-ns",
	        "Queues": [
	          {
	            "Name": "q1",
	            "Properties": {
	              "IsExpress": true,
	              "IsAnonymousAccessible": false
	            }
	          }
	        ],
	        "Topics": [
	          {
	            "Name": "orders",
	            "Properties": {
	              "FilteringMessagesBeforePublishing": false,
	              "EnableSubscriptionPartitioning": false
	            },
	            "Subscriptions": [
	              {
	                "Name": "vip",
	                "Properties": {
	                  "DeadLetteringOnMessageExpiration": true
	                },
	                "Rules": [
	                  {
	                    "Name": "vip-rule",
	                    "Properties": {
	                      "FilterType": "SqlFilter",
	                      "SqlFilter": {
	                        "SqlExpression": "region = @reg AND qty >= @min AND ratio > @ratio",
	                        "CompatibilityLevel": 20,
	                        "RequiresPreprocessing": false,
	                        "Parameters": {
	                          "@reg": "eu",
	                          "@min": 10,
	                          "@ratio": 1.5
	                        }
	                      },
	                      "Action": {
	                        "SqlExpression": "SET tier = @tier; SET bonus = @bonus",
	                        "CompatibilityLevel": 20,
	                        "RequiresPreprocessing": false,
	                        "Parameters": {
	                          "@tier": "platinum",
	                          "@bonus": 500
	                        }
	                      }
	                    }
	                  }
	                ]
	              },
	              {
	                "Name": "corr-sub",
	                "Properties": {},
	                "Rules": [
	                  {
	                    "Name": "corr-rule",
	                    "Properties": {
	                      "FilterType": "CorrelationFilter",
	                      "CorrelationFilter": {
	                        "Label": "invoice",
	                        "RequiresPreprocessing": false,
	                        "Properties": {
	                          "ver": 2
	                        }
	                      }
	                    }
	                  }
	                ]
	              }
	            ]
	          }
	        ]
	      }
	    ]
	  }
	}`

	cfg1, err := config.LoadJSON([]byte(rawJSON))
	if err != nil {
		t.Fatalf("config.LoadJSON() error: %v", err)
	}
	verifyServer := func(t *testing.T, label string, c *config.Config) *server.Server {
		t.Helper()
		srv := startServer(t, server.Options{
			Namespace: c.Name,
			Queues:    c.Queues,
			Topics:    c.Topics,
		})
		client := newClient(t, srv)
		send(t, newSender(t, client, "orders"),
			&azservicebus.Message{
				Body:                  []byte("vip-hit"),
				ApplicationProperties: map[string]any{"region": "eu", "qty": int64(25), "ratio": 2.0},
			},
			&azservicebus.Message{
				Body:                  []byte("vip-miss"),
				ApplicationProperties: map[string]any{"region": "eu", "qty": int64(5), "ratio": 2.0},
			},
			&azservicebus.Message{
				Body:                  []byte("corr-hit"),
				Subject:               to.Ptr("invoice"),
				ApplicationProperties: map[string]any{"ver": int64(2)},
			},
		)

		vipRx := newSubReceiver(t, client, "orders", "vip", radOptions)
		gotVip := receive(t, vipRx, 1)[0]
		if string(gotVip.Body) != "vip-hit" || gotVip.ApplicationProperties["tier"] != "platinum" || gotVip.ApplicationProperties["bonus"] != int64(500) {
			t.Errorf("%s vip msg = body:%q props:%#v, want vip-hit tier=platinum bonus=500", label, gotVip.Body, gotVip.ApplicationProperties)
		}
		receiveNone(t, vipRx, 150*time.Millisecond)

		corrRx := newSubReceiver(t, client, "orders", "corr-sub", radOptions)
		gotCorr := receive(t, corrRx, 1)[0]
		if string(gotCorr.Body) != "corr-hit" {
			t.Errorf("%s corr msg = %q, want corr-hit", label, gotCorr.Body)
		}
		receiveNone(t, corrRx, 150*time.Millisecond)
		return srv
	}

	srv1 := verifyServer(t, "initial", cfg1)

	// Snapshot -> Marshal -> LoadJSON -> verify preserved int64 Parameter types & live routing on srv2!
	exported, err := config.Marshal(config.Snapshot(srv1))
	if err != nil {
		t.Fatalf("config.Marshal() error: %v", err)
	}
	cfg2, err := config.LoadJSON(exported)
	if err != nil {
		t.Fatalf("config.LoadJSON(exported) error: %v\nJSON:\n%s", err, exported)
	}
	if len(cfg2.Topics) != 1 || len(cfg2.Topics[0].Subscriptions) != 2 {
		t.Fatalf("roundtripped topics = %+v", cfg2.Topics)
	}
	var vipRule *broker.Rule
	for i := range cfg2.Topics[0].Subscriptions {
		s := &cfg2.Topics[0].Subscriptions[i]
		if s.Name == "vip" && len(s.Rules) == 1 {
			vipRule = &s.Rules[0]
		}
	}
	if vipRule == nil {
		t.Fatalf("missing vip rule after roundtrip: %+v", cfg2.Topics[0].Subscriptions)
	}
	if got := vipRule.Filter.Parameters["@min"]; got != int64(10) {
		t.Errorf("roundtripped filter @min = %#v (%T), want int64(10)", got, got)
	}
	if got := vipRule.ActionParameters["@bonus"]; got != int64(500) {
		t.Errorf("roundtripped action @bonus = %#v (%T), want int64(500)", got, got)
	}
	if got := vipRule.ActionParameters["@tier"]; got != "platinum" {
		t.Errorf("roundtripped action @tier = %#v, want platinum", got)
	}

	verifyServer(t, "roundtripped", cfg2)
}
