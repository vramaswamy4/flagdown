package main

import (
	"context"
	"encoding/json"
	"flagdown/shared/contracts"
	pb "flagdown/shared/proto/trip"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeTripClient stands in for the trip service. A nil func fails the test if
// the handler calls it.
type fakeTripClient struct {
	t       *testing.T
	preview func(*pb.PreviewTripRequest) (*pb.PreviewTripResponse, error)
	create  func(*pb.CreateTripRequest) (*pb.CreateTripResponse, error)
}

func (f *fakeTripClient) PreviewTrip(ctx context.Context, in *pb.PreviewTripRequest, _ ...grpc.CallOption) (*pb.PreviewTripResponse, error) {
	if f.preview == nil {
		f.t.Fatal("PreviewTrip called unexpectedly")
	}
	return f.preview(in)
}

func (f *fakeTripClient) CreateTrip(ctx context.Context, in *pb.CreateTripRequest, _ ...grpc.CallOption) (*pb.CreateTripResponse, error) {
	if f.create == nil {
		f.t.Fatal("CreateTrip called unexpectedly")
	}
	return f.create(in)
}

func call(handler http.HandlerFunc, body string) (*httptest.ResponseRecorder, contracts.APIResponse) {
	rec := httptest.NewRecorder()
	handler(rec, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body)))

	var resp contracts.APIResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	return rec, resp
}

const previewBody = `{"userID":"rider-1","pickup":{"latitude":37.27,"longitude":-121.91},"destination":{"latitude":37.32,"longitude":-121.92}}`

func TestPreviewTripForwardsTheRequest(t *testing.T) {
	var got *pb.PreviewTripRequest
	h := &tripHandlers{trip: &fakeTripClient{t: t, preview: func(in *pb.PreviewTripRequest) (*pb.PreviewTripResponse, error) {
		got = in
		return &pb.PreviewTripResponse{Route: &pb.Route{Distance: 6714.2}}, nil
	}}}

	rec, resp := call(h.previewTrip, previewBody)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status %d, want 201: %s", rec.Code, rec.Body)
	}
	if resp.Data == nil || resp.Error != nil {
		t.Fatalf("want data and no error, got %s", rec.Body)
	}
	if got.GetUserID() != "rider-1" ||
		got.GetStartLocation().GetLatitude() != 37.27 || got.GetStartLocation().GetLongitude() != -121.91 ||
		got.GetEndLocation().GetLatitude() != 37.32 || got.GetEndLocation().GetLongitude() != -121.92 {
		t.Errorf("trip service received %v", got)
	}
}

func TestPreviewTripMapsTripServiceErrors(t *testing.T) {
	tests := []struct {
		code       codes.Code
		wantStatus int
		wantCode   string
	}{
		{codes.InvalidArgument, http.StatusBadRequest, "invalid_argument"},
		{codes.NotFound, http.StatusNotFound, "not_found"},
		{codes.PermissionDenied, http.StatusForbidden, "permission_denied"},
		{codes.Unavailable, http.StatusServiceUnavailable, "unavailable"},
		{codes.DeadlineExceeded, http.StatusGatewayTimeout, "timeout"},
		{codes.Internal, http.StatusInternalServerError, "internal"},
	}

	for _, tt := range tests {
		t.Run(tt.code.String(), func(t *testing.T) {
			h := &tripHandlers{trip: &fakeTripClient{t: t, preview: func(*pb.PreviewTripRequest) (*pb.PreviewTripResponse, error) {
				return nil, status.Error(tt.code, "get route: secret detail")
			}}}

			rec, resp := call(h.previewTrip, previewBody)

			if rec.Code != tt.wantStatus {
				t.Errorf("status %d, want %d", rec.Code, tt.wantStatus)
			}
			if resp.Error == nil || resp.Error.Code != tt.wantCode {
				t.Fatalf("error body %s, want code %q", rec.Body, tt.wantCode)
			}
			if tt.code == codes.Internal && strings.Contains(resp.Error.Message, "secret") {
				t.Errorf("internal error details leaked: %q", resp.Error.Message)
			}
		})
	}
}

func TestBadRequestsNeverReachTheTripService(t *testing.T) {
	h := &tripHandlers{trip: &fakeTripClient{t: t}} // any call fails the test

	tests := []struct {
		name    string
		handler http.HandlerFunc
		body    string
	}{
		{"preview, not JSON", h.previewTrip, `pickup=here`},
		{"preview, no user", h.previewTrip, `{"pickup":{"latitude":1,"longitude":1}}`},
		{"start, no fare", h.startTrip, `{"userID":"rider-1"}`},
		{"start, no user", h.startTrip, `{"rideFareID":"abc"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec, resp := call(tt.handler, tt.body)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("status %d, want 400", rec.Code)
			}
			if resp.Error == nil {
				t.Errorf("want a JSON error body, got %s", rec.Body)
			}
		})
	}
}

func TestStartTripReturnsTheTripID(t *testing.T) {
	h := &tripHandlers{trip: &fakeTripClient{t: t, create: func(in *pb.CreateTripRequest) (*pb.CreateTripResponse, error) {
		if in.GetRideFareID() != "fare-1" || in.GetUserID() != "rider-1" {
			t.Errorf("trip service received %v", in)
		}
		return &pb.CreateTripResponse{TripID: "trip-1"}, nil
	}}}

	rec, _ := call(h.startTrip, `{"rideFareID":"fare-1","userID":"rider-1"}`)

	if rec.Code != http.StatusCreated || !strings.Contains(rec.Body.String(), `"tripID":"trip-1"`) {
		t.Fatalf("got %d %s", rec.Code, rec.Body)
	}
}
