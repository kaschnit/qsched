package ptr

// Deref dereferences ptr, returning the zero value of T if ptr is nil.
func Deref[T any](ptr *T) T {
	if ptr == nil {
		var zero T
		return zero
	}

	return *ptr
}
