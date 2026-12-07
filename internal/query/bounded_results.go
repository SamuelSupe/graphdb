package query

type boundedResults struct {
	heap  *topKHeap[Result]
	specs []SortSpec
}

func newBoundedResults(specs []SortSpec, keep int) *boundedResults {
	return &boundedResults{
		specs: specs,
		heap: newTopKHeap(keep, func(a, b Result) bool {
			return compareResults(a, b, specs) < 0
		}),
	}
}

func (results *boundedResults) Add(result Result) {
	if results == nil {
		return
	}
	if len(results.specs) > 0 && result.Path != nil && result.identity == "" {
		result.identity = resultIdentity(result)
	}
	results.heap.Add(result)
}

func (results *boundedResults) Len() int {
	if results == nil {
		return 0
	}
	return results.heap.Len()
}

func (results *boundedResults) Sorted() []Result {
	if results == nil {
		return nil
	}
	sortResults(results.heap.items, results.specs)
	return results.heap.items
}
