package main

import (
	"encoding/json"
	"os"
	"path/filepath"
)

// loadRemoteStatsFile reads the tiny persisted quota cache used by statfs.
func loadRemoteStatsFile(path string) (*RemoteStats, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var rs RemoteStats
	if err := json.Unmarshal(data, &rs); err != nil {
		return nil, err
	}
	return &rs, nil
}

func saveRemoteStatsFile(path string, rs *RemoteStats) error {
	if path == "" || rs == nil {
		return nil
	}
	data, err := json.Marshal(rs)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0600); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}
