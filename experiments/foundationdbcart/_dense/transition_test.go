//go:build denseprofile

package main

type writePhase struct {
	Late, Busy, OK int
	WriteUS        [2]int64
	writes         []int64
}
type deliveryPhase struct {
	Acked int
	LagUS [2]int64
	lag   []int64
}

func sequence(layout byte) string {
	switch layout {
	case 'X':
		return "UHU"
	case 'Y':
		return "HUH"
	default:
		return string(layout)
	}
}

func adaptiveLabels(rate int) []string {
	layouts := []string{"U1", "H1", "H2", "U2"}
	if rate == 512 {
		layouts = append(layouts, "M2", "X2", "Y2")
	}
	var labels []string
	for _, layout := range layouts {
		for _, mode := range []string{"F", "W", "A"} {
			labels = append(labels, layout[:1]+mode+layout[1:])
		}
	}
	for i := len(labels) - 1; i >= 0; i-- {
		labels = append(labels, labels[i])
	}
	return labels
}
