package util

import (
	"archive/zip"
	"io"
	"os"
	"path/filepath"
)

func ZipFiles(source, target string) error {
	zipFile, err := os.Create(target)
	if err != nil {
		return err
	}

	if err := writeZip(zipFile, source); err != nil {
		_ = zipFile.Close()
		return err
	}

	return zipFile.Close()
}

func writeZip(out io.Writer, source string) error {
	zipWriter := zip.NewWriter(out)

	err := filepath.Walk(source, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}

		if info.IsDir() {
			return nil
		}

		relPath, err := filepath.Rel(source, path)
		if err != nil {
			return err
		}

		file, err := os.Open(path)
		if err != nil {
			return err
		}
		defer func() { _ = file.Close() }()

		w, err := zipWriter.Create(relPath)
		if err != nil {
			return err
		}
		_, err = io.Copy(w, file)
		return err
	})
	if err != nil {
		return err
	}

	return zipWriter.Close()
}
