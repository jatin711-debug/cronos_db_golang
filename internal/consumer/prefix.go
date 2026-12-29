package consumer

// prefixEnd returns the first key after every key that starts with prefix,
// which must not be empty or consist of 0xff bytes only. It is the exclusive
// upper bound of a scan over a prefix whatever follows the prefix: names come
// from clients, and may begin with any byte.
//
// Scans used to end at the prefix followed by '~' (0x7e). A name that began
// with '~', or with any character outside ASCII, sorts after that, so it was
// stored and never read back.
func prefixEnd(prefix string) []byte {
	end := []byte(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}
