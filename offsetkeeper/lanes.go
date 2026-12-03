package offsetkeeper

// lanes splits a partition's items (offset order) into the lanes that run
// concurrently: one lane for the whole partition with ByPartition, else one per
// key. A nil key is its own lane and an empty non-nil key is a key; lanes keep
// their items in offset order and are returned in order of first appearance.
func (w *worker) lanes(items []*item) [][]*item {
	if w.cfg.Ordering != ByKey {
		return [][]*item{items}
	}
	var (
		out     [][]*item
		byKey   = map[string]int{}
		nilLane = -1
	)
	for _, it := range items {
		i := nilLane
		if it.rec.Key == nil {
			if nilLane < 0 {
				nilLane = len(out)
				i = nilLane
				out = append(out, nil)
			}
		} else if j, ok := byKey[string(it.rec.Key)]; ok {
			i = j
		} else {
			i = len(out)
			byKey[string(it.rec.Key)] = i
			out = append(out, nil)
		}
		out[i] = append(out[i], it)
	}
	return out
}
