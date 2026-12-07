package sokv

import "bytes"

// seekBefore finds the last leaf below an exclusive upper bound. nil means the
// rightmost leaf. lower is its routing fence, not its first live key: vacuum may
// empty a leaf. Strict fence comparisons also handle a split whose parent has
// not yet been updated. Readers only use immutable published page views.
func (t *blinkTree) seekBefore(end []byte) (leaf *diskPage, lower []byte, err error) {
	id := t.root.Load()
	for {
		p, err := t.loadPage(id)
		if err != nil {
			return nil, nil, err
		}
		if p.high != nil && (end == nil || t.compare(p.high, end) < 0) {
			if p.right == 0 {
				return nil, nil, ErrCorrupt
			}
			lower, id = p.high, p.right
			continue
		}
		if p.kind == pageLeaf {
			return p, lower, nil
		}
		if p.kind != pageBranch {
			return nil, nil, ErrCorrupt
		}
		i := len(p.keys)
		if end != nil {
			i, _ = t.search(p, end) // Equality descends left of the separator.
		}
		if i > 0 {
			lower = p.keys[i-1]
		}
		id = p.refs[i]
	}
}

// There are no persistent left links. Read each leaf backwards, then seek its
// predecessor through the root. Cost is O(height) per leaf, not per record;
// neither a forward full scan nor a writer/structural latch is required.
func (t *blinkTree) scanReverseLimit(start, end []byte, limit int) ([]keyHead, error) {
	var out []keyHead
	upper := end
	for {
		p, lower, err := t.seekBefore(upper)
		if err != nil {
			return nil, err
		}
		for i := len(p.keys) - 1; i >= 0; i-- {
			key := p.keys[i]
			if upper != nil && t.compare(key, upper) >= 0 {
				continue
			}
			if t.compare(key, start) < 0 {
				return out, nil
			}
			out = append(out, keyHead{bytes.Clone(key), p.refs[i]})
			if limit > 0 && len(out) >= limit {
				return out, nil
			}
		}
		if lower == nil || t.compare(lower, start) <= 0 {
			return out, nil
		}
		if upper != nil && t.compare(lower, upper) >= 0 {
			return nil, ErrCorrupt
		}
		upper = lower
	}
}
