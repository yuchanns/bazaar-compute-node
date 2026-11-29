package storage

// ActiveDocLockCount exposes activeDocLockCount solely for package storage_test.
func (s *PluginCollectionStore) ActiveDocLockCount() int {
	return s.activeDocLockCount()
}
