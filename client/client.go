// Package client is the public Go client for a Tengen controller.
package client

import (
	"context"
	"encoding/json"
	"errors"
	"io"

	"github.com/clnv/tengen"
	protocol "github.com/clnv/tengen/internal/protocol/tengenv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Client struct {
	connection *grpc.ClientConn
	protocol   protocol.ControlPlaneServiceClient
}

const maxMessageSize = 32 << 20

// Dial opens a plaintext connection. V0.1 controllers must only be exposed on
// trusted networks.
func Dial(_ context.Context, address string, options ...grpc.DialOption) (*Client, error) {
	options = append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMessageSize), grpc.MaxCallSendMsgSize(maxMessageSize)),
	}, options...)
	connection, err := grpc.NewClient(address, options...)
	if err != nil {
		return nil, err
	}
	return &Client{connection: connection, protocol: protocol.NewControlPlaneServiceClient(connection)}, nil
}

func (c *Client) Close() error { return c.connection.Close() }

func (c *Client) Submit(ctx context.Context, test tengen.Test) (tengen.Run, error) {
	test = test.WithDefaults()
	if err := test.Validate(); err != nil {
		return tengen.Run{}, err
	}
	data, err := json.Marshal(test)
	if err != nil {
		return tengen.Run{}, err
	}
	response, err := c.protocol.Submit(ctx, &protocol.SubmitRequest{TestJson: data})
	if err != nil {
		return tengen.Run{}, err
	}
	var run tengen.Run
	return run, json.Unmarshal(response.RunJson, &run)
}

func (c *Client) Get(ctx context.Context, id string) (tengen.Run, *tengen.Summary, error) {
	response, err := c.protocol.Get(ctx, &protocol.GetRequest{RunId: id})
	if err != nil {
		return tengen.Run{}, nil, err
	}
	return decodeRun(response.RunJson, response.SummaryJson)
}

func (c *Client) List(ctx context.Context, limit int) ([]tengen.Run, error) {
	response, err := c.protocol.List(ctx, &protocol.ListRequest{Limit: uint32(max(0, limit))})
	if err != nil {
		return nil, err
	}
	runs := make([]tengen.Run, 0, len(response.RunsJson))
	for _, data := range response.RunsJson {
		var run tengen.Run
		if err := json.Unmarshal(data, &run); err != nil {
			return nil, err
		}
		runs = append(runs, run)
	}
	return runs, nil
}

func (c *Client) Stop(ctx context.Context, id, reason string) (tengen.Run, *tengen.Summary, error) {
	response, err := c.protocol.Stop(ctx, &protocol.StopRequest{RunId: id, Reason: reason})
	if err != nil {
		return tengen.Run{}, nil, err
	}
	return decodeRun(response.RunJson, response.SummaryJson)
}

type Update struct {
	Run     tengen.Run
	Summary *tengen.Summary
}

func (c *Client) Watch(ctx context.Context, id string) (<-chan Update, <-chan error) {
	updates := make(chan Update)
	errorsChannel := make(chan error, 1)
	go func() {
		defer close(updates)
		defer close(errorsChannel)
		stream, err := c.protocol.Watch(ctx, &protocol.WatchRequest{RunId: id})
		if err != nil {
			errorsChannel <- err
			return
		}
		for {
			response, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return
			}
			if err != nil {
				errorsChannel <- err
				return
			}
			run, summary, err := decodeRun(response.RunJson, response.SummaryJson)
			if err != nil {
				errorsChannel <- err
				return
			}
			select {
			case updates <- Update{Run: run, Summary: summary}:
			case <-ctx.Done():
				return
			}
		}
	}()
	return updates, errorsChannel
}

func decodeRun(runJSON, summaryJSON []byte) (tengen.Run, *tengen.Summary, error) {
	var run tengen.Run
	if err := json.Unmarshal(runJSON, &run); err != nil {
		return run, nil, err
	}
	if len(summaryJSON) == 0 {
		return run, nil, nil
	}
	var summary tengen.Summary
	if err := json.Unmarshal(summaryJSON, &summary); err != nil {
		return run, nil, err
	}
	return run, &summary, nil
}
