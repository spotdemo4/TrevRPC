package main

import (
	"testing"

	"trev.zip/llc/trevrpc/trevrpc-go/cmd/trevrpc-interop/interoppb"
)

// fullEditionsAnswer is what the server answers the first call of the
// editions scenario with.
func fullEditionsAnswer() editionsAnswer {
	return editionsAnswer{
		textPresent: true,
		count:       42,
		point:       &[2]int32{2, -1},
		packed:      []int32{4, 5, 70000},
		expanded:    []int32{1, 2, 300},
		openLevel:   interoppb.OpenLevel_OPEN_LEVEL_HIGH.Enum(),
		closedLevel: interoppb.ClosedLevel_CLOSED_LEVEL_HIGH.Enum(),
		points:      [][2]int32{{3, 4}, {1, 2}},
	}
}

func fullEditionsRequest() *interoppb.EditionsRequest {
	request := &interoppb.EditionsRequest{}
	request.SetText("")
	request.SetCount(41)
	request.SetPoint(editionsPoint(-1, 2))
	request.SetPacked([]int32{1, 2, 300})
	request.SetExpanded([]int32{4, 5, 70000})
	request.SetOpenLevel(interoppb.OpenLevel_OPEN_LEVEL_HIGH)
	request.SetClosedLevel(interoppb.ClosedLevel_CLOSED_LEVEL_HIGH)
	request.SetPoints([]*interoppb.EditionsPoint{editionsPoint(1, 2), editionsPoint(3, 4)})
	return request
}

func TestEditionsEchoAnswersAsTheReadmeSays(t *testing.T) {
	full, err := editionsEchoServer{}.Unary(t.Context(), fullEditionsRequest())
	if err != nil {
		t.Fatal(err)
	}
	if err := expectEditionsResponse(full, fullEditionsAnswer()); err != nil {
		t.Errorf("full request: %v", err)
	}
	empty, err := editionsEchoServer{}.Unary(t.Context(), &interoppb.EditionsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if err := expectEditionsResponse(empty, editionsAnswer{count: 1}); err != nil {
		t.Errorf("empty request: %v", err)
	}
}

// The server's answer holds only what the request held: a field it did not
// carry is absent, not set to its default.
func TestEditionsEchoLeavesAbsentFieldsAbsent(t *testing.T) {
	request := &interoppb.EditionsRequest{}
	request.SetText("")
	response, err := editionsEchoServer{}.Unary(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	if !response.GetTextPresent() || !response.HasText() || response.HasPoint() || response.HasOpenLevel() || response.HasClosedLevel() {
		t.Fatalf("response = %v, want only text present", response)
	}
}

func TestExpectEditionsResponseChecksEveryField(t *testing.T) {
	answer := func(change func(*interoppb.EditionsResponse)) error {
		response, err := editionsEchoServer{}.Unary(t.Context(), fullEditionsRequest())
		if err != nil {
			t.Fatal(err)
		}
		change(response)
		return expectEditionsResponse(response, fullEditionsAnswer())
	}
	for name, change := range map[string]func(*interoppb.EditionsResponse){
		"text_present": func(r *interoppb.EditionsResponse) { r.SetTextPresent(false) },
		"text":         func(r *interoppb.EditionsResponse) { r.ClearText() },
		"count":        func(r *interoppb.EditionsResponse) { r.SetCount(41) },
		"point":        func(r *interoppb.EditionsResponse) { r.SetPoint(editionsPoint(-1, 2)) },
		"packed":       func(r *interoppb.EditionsResponse) { r.SetPacked([]int32{1, 2, 300}) },
		"expanded":     func(r *interoppb.EditionsResponse) { r.SetExpanded(nil) },
		"open_level":   func(r *interoppb.EditionsResponse) { r.ClearOpenLevel() },
		"closed_level": func(r *interoppb.EditionsResponse) { r.SetClosedLevel(interoppb.ClosedLevel_CLOSED_LEVEL_LOW) },
		"points": func(r *interoppb.EditionsResponse) {
			r.SetPoints([]*interoppb.EditionsPoint{editionsPoint(1, 2), editionsPoint(3, 4)})
		},
	} {
		if err := answer(change); err == nil {
			t.Errorf("a response with a changed %s passed", name)
		}
	}
}
