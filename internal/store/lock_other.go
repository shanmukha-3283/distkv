//go:build !unix

package store

import "os"

func acquireDirLock(string) (*os.File, error) {
	return nil, nil
}

func releaseDirLock(*os.File) error {
	return nil
}
