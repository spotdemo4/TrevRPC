package main

import (
	"context"
	"fmt"
	"slices"

	"trev.zip/llc/trevrpc/trevrpc-go/cmd/trevrpc-interop/interoppb"
)

// editionsEchoServer implements EditionsEcho in interop/README.md. Its
// messages come from an edition 2024 file, so protoc-gen-go generates them
// with the opaque API: presence is read with Has methods and set with Set
// methods.
type editionsEchoServer struct{}

func (editionsEchoServer) Unary(_ context.Context, request *interoppb.EditionsRequest) (*interoppb.EditionsResponse, error) {
	response := &interoppb.EditionsResponse{}
	response.SetTextPresent(request.HasText())
	if request.HasText() {
		response.SetText(request.GetText())
	}
	response.SetCount(request.GetCount() + 1)
	if request.HasPoint() {
		response.SetPoint(swappedPoint(request.GetPoint()))
	}
	response.SetPacked(slices.Clone(request.GetExpanded()))
	response.SetExpanded(slices.Clone(request.GetPacked()))
	if request.HasOpenLevel() {
		response.SetOpenLevel(request.GetOpenLevel())
	}
	if request.HasClosedLevel() {
		response.SetClosedLevel(request.GetClosedLevel())
	}
	points := make([]*interoppb.EditionsPoint, 0, len(request.GetPoints()))
	for _, point := range slices.Backward(request.GetPoints()) {
		points = append(points, copiedPoint(point))
	}
	response.SetPoints(points)
	return response, nil
}

// swappedPoint is point with x and y swapped.
func swappedPoint(point *interoppb.EditionsPoint) *interoppb.EditionsPoint {
	swapped := &interoppb.EditionsPoint{}
	swapped.SetX(point.GetY())
	swapped.SetY(point.GetX())
	return swapped
}

// copiedPoint is a point with the coordinates of point.
func copiedPoint(point *interoppb.EditionsPoint) *interoppb.EditionsPoint {
	copied := &interoppb.EditionsPoint{}
	copied.SetX(point.GetX())
	copied.SetY(point.GetY())
	return copied
}

// editionsPoint is a point with the coordinates x and y.
func editionsPoint(x, y int32) *interoppb.EditionsPoint {
	point := &interoppb.EditionsPoint{}
	point.SetX(x)
	point.SetY(y)
	return point
}

// runEditions is the editions scenario: a call that sets every field, and one
// that sets none, whose answers must hold what the server decoded, transformed
// as interop/README.md says, with the presence of the fields that track it.
func runEditions(ctx context.Context, env *scenarioEnv) error {
	request := &interoppb.EditionsRequest{}
	request.SetText("")
	request.SetCount(41)
	request.SetPoint(editionsPoint(-1, 2))
	request.SetPacked([]int32{1, 2, 300})
	request.SetExpanded([]int32{4, 5, 70000})
	request.SetOpenLevel(interoppb.OpenLevel_OPEN_LEVEL_HIGH)
	request.SetClosedLevel(interoppb.ClosedLevel_CLOSED_LEVEL_HIGH)
	request.SetPoints([]*interoppb.EditionsPoint{editionsPoint(1, 2), editionsPoint(3, 4)})
	response, err := env.editions.Unary(ctx, request)
	if err != nil {
		return fmt.Errorf("full request: %w", err)
	}
	if err := expectEditionsResponse(response, editionsAnswer{
		textPresent: true,
		count:       42,
		point:       &[2]int32{2, -1},
		packed:      []int32{4, 5, 70000},
		expanded:    []int32{1, 2, 300},
		openLevel:   interoppb.OpenLevel_OPEN_LEVEL_HIGH.Enum(),
		closedLevel: interoppb.ClosedLevel_CLOSED_LEVEL_HIGH.Enum(),
		points:      [][2]int32{{3, 4}, {1, 2}},
	}); err != nil {
		return fmt.Errorf("full request: %w", err)
	}

	response, err = env.editions.Unary(ctx, &interoppb.EditionsRequest{})
	if err != nil {
		return fmt.Errorf("empty request: %w", err)
	}
	if err := expectEditionsResponse(response, editionsAnswer{count: 1}); err != nil {
		return fmt.Errorf("empty request: %w", err)
	}
	return nil
}

// editionsAnswer is what an EditionsResponse must hold. A nil point, openLevel
// or closedLevel must be absent from the response, and text is present, and
// empty, exactly when textPresent is set.
type editionsAnswer struct {
	textPresent bool
	count       int32
	point       *[2]int32
	packed      []int32
	expanded    []int32
	openLevel   *interoppb.OpenLevel
	closedLevel *interoppb.ClosedLevel
	points      [][2]int32
}

// expectEditionsResponse checks every field of response against want,
// presence included.
func expectEditionsResponse(response *interoppb.EditionsResponse, want editionsAnswer) error {
	if response.GetTextPresent() != want.textPresent {
		return fmt.Errorf("text_present = %v, want %v", response.GetTextPresent(), want.textPresent)
	}
	if response.HasText() != want.textPresent {
		return fmt.Errorf("text present = %v, want %v", response.HasText(), want.textPresent)
	}
	if response.GetText() != "" {
		return fmt.Errorf("text = %q, want empty", response.GetText())
	}
	if response.GetCount() != want.count {
		return fmt.Errorf("count = %d, want %d", response.GetCount(), want.count)
	}
	if err := expectEditionsPoint(response, want.point); err != nil {
		return err
	}
	if !slices.Equal(response.GetPacked(), want.packed) {
		return fmt.Errorf("packed = %v, want %v", response.GetPacked(), want.packed)
	}
	if !slices.Equal(response.GetExpanded(), want.expanded) {
		return fmt.Errorf("expanded = %v, want %v", response.GetExpanded(), want.expanded)
	}
	if err := expectEditionsLevels(response, want); err != nil {
		return err
	}
	got := make([][2]int32, 0, len(response.GetPoints()))
	for _, point := range response.GetPoints() {
		got = append(got, [2]int32{point.GetX(), point.GetY()})
	}
	if !slices.Equal(got, want.points) {
		return fmt.Errorf("points = %v, want %v", got, want.points)
	}
	return nil
}

func expectEditionsPoint(response *interoppb.EditionsResponse, want *[2]int32) error {
	if response.HasPoint() != (want != nil) {
		return fmt.Errorf("point present = %v, want %v", response.HasPoint(), want != nil)
	}
	if want == nil {
		return nil
	}
	point := response.GetPoint()
	if !point.HasX() || !point.HasY() || point.GetX() != want[0] || point.GetY() != want[1] {
		return fmt.Errorf("point = (%d, %d), want (%d, %d)", point.GetX(), point.GetY(), want[0], want[1])
	}
	return nil
}

func expectEditionsLevels(response *interoppb.EditionsResponse, want editionsAnswer) error {
	if response.HasOpenLevel() != (want.openLevel != nil) {
		return fmt.Errorf("open_level present = %v, want %v", response.HasOpenLevel(), want.openLevel != nil)
	}
	if want.openLevel != nil && response.GetOpenLevel() != *want.openLevel {
		return fmt.Errorf("open_level = %v, want %v", response.GetOpenLevel(), *want.openLevel)
	}
	if response.HasClosedLevel() != (want.closedLevel != nil) {
		return fmt.Errorf("closed_level present = %v, want %v", response.HasClosedLevel(), want.closedLevel != nil)
	}
	if want.closedLevel != nil && response.GetClosedLevel() != *want.closedLevel {
		return fmt.Errorf("closed_level = %v, want %v", response.GetClosedLevel(), *want.closedLevel)
	}
	return nil
}
