package e2e

import (
	"context"
	"sort"
	"strconv"
	"sync"

	loggingpb "cloud.google.com/go/logging/apiv2/loggingpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// fakeLogging is a minimal in-memory LoggingServiceV2 read path. It records every
// ListLogEntries request so tests can assert the wire contract Grapple produces,
// and serves a configured entry set with offset pagination. It deliberately does
// not evaluate filter expressions: filtering is a server responsibility, so the
// tests assert the filter Grapple sends instead of emulating query semantics.
type fakeLogging struct {
	loggingpb.UnimplementedLoggingServiceV2Server

	mu       sync.Mutex
	entries  []*loggingpb.LogEntry
	requests []*loggingpb.ListLogEntriesRequest
	errors   []error
}

func (f *fakeLogging) SetEntries(entries ...*loggingpb.LogEntry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries = entries
}

func (f *fakeLogging) EnqueueError(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.errors = append(f.errors, err)
}

func (f *fakeLogging) Requests() []*loggingpb.ListLogEntriesRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*loggingpb.ListLogEntriesRequest(nil), f.requests...)
}

func (f *fakeLogging) ListLogEntries(_ context.Context, req *loggingpb.ListLogEntriesRequest) (*loggingpb.ListLogEntriesResponse, error) {
	f.mu.Lock()
	f.requests = append(f.requests, proto.Clone(req).(*loggingpb.ListLogEntriesRequest))
	if len(f.errors) > 0 {
		err := f.errors[0]
		f.errors = f.errors[1:]
		f.mu.Unlock()
		return nil, err
	}
	entries := append([]*loggingpb.LogEntry(nil), f.entries...)
	f.mu.Unlock()

	sort.SliceStable(entries, func(i, j int) bool {
		ti, tj := entries[i].GetTimestamp().AsTime(), entries[j].GetTimestamp().AsTime()
		if req.GetOrderBy() == "timestamp desc" {
			return ti.After(tj)
		}
		return ti.Before(tj)
	})

	offset := 0
	if token := req.GetPageToken(); token != "" {
		var err error
		offset, err = strconv.Atoi(token)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "invalid page token %q", token)
		}
	}
	if offset > len(entries) {
		offset = len(entries)
	}
	size := int(req.GetPageSize())
	if size <= 0 || offset+size > len(entries) {
		size = len(entries) - offset
	}
	end := offset + size

	resp := &loggingpb.ListLogEntriesResponse{Entries: entries[offset:end]}
	if end < len(entries) {
		resp.NextPageToken = strconv.Itoa(end)
	}
	return resp, nil
}
