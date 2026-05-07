// Package testdata provides test fixture helpers for Kdoc tests.
// It generates minimal but structurally valid PDFs for use across all test packages.
package testdata

import (
	"fmt"
	"strings"
)

// MakePDF generates a minimal valid single-page PDF containing the given page texts.
// The result passes http.DetectContentType (starts with %PDF-) and is parseable
// by the ledongthuc/pdf library used in extractText.
//
// Each entry in pageTexts becomes a separate page. If pageTexts is empty the
// PDF has one blank page.
func MakePDF(pageTexts ...string) []byte {
	if len(pageTexts) == 0 {
		pageTexts = []string{""}
	}

	var sb strings.Builder

	header := "%PDF-1.4\n"
	sb.WriteString(header)

	// We will collect objects as strings and compute offsets dynamically.
	type obj struct {
		n    int
		body string
	}

	// Catalog (obj 1) and Pages (obj 2) are always present.
	// Each page has: Page dict + content stream + font resource already in Pages.
	// Object layout: 1=Catalog, 2=Pages, then for each page: (3+2i)=Page, (4+2i)=Content
	// Font is shared as the last object.

	n := len(pageTexts)
	pageObjNums := make([]int, n)
	contentObjNums := make([]int, n)
	for i := range pageTexts {
		pageObjNums[i] = 3 + 2*i
		contentObjNums[i] = 4 + 2*i
	}
	fontObjNum := 3 + 2*n // after all page pairs

	// Build kids array for Pages dict
	kids := "["
	for i, num := range pageObjNums {
		if i > 0 {
			kids += " "
		}
		kids += fmt.Sprintf("%d 0 R", num)
	}
	kids += "]"

	totalObjs := fontObjNum // 1..fontObjNum

	// We'll build all object bodies first, then compute offsets.
	bodies := make([]string, totalObjs+1) // 1-indexed

	// obj 1: Catalog
	bodies[1] = fmt.Sprintf("1 0 obj\n<</Type /Catalog /Pages 2 0 R>>\nendobj\n")

	// obj 2: Pages
	bodies[2] = fmt.Sprintf("2 0 obj\n<</Type /Pages /Kids %s /Count %d>>\nendobj\n", kids, n)

	// page + content objects
	for i, text := range pageTexts {
		pageNum := pageObjNums[i]
		contentNum := contentObjNums[i]

		streamBody := fmt.Sprintf("BT /F1 12 Tf 72 720 Td (%s) Tj ET\n", escapePDFString(text))
		bodies[contentNum] = fmt.Sprintf(
			"%d 0 obj\n<</Length %d>>\nstream\n%sendstream\nendobj\n",
			contentNum, len(streamBody), streamBody,
		)
		bodies[pageNum] = fmt.Sprintf(
			"%d 0 obj\n<</Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents %d 0 R /Resources <</Font <</F1 %d 0 R>>>>>>\nendobj\n",
			pageNum, contentNum, fontObjNum,
		)
	}

	// font object
	bodies[fontObjNum] = fmt.Sprintf(
		"%d 0 obj\n<</Type /Font /Subtype /Type1 /BaseFont /Helvetica>>\nendobj\n",
		fontObjNum,
	)

	// Compute byte offsets: header is already written; objects start after header.
	offsets := make([]int, totalObjs+1)
	pos := len(header)
	for i := 1; i <= totalObjs; i++ {
		offsets[i] = pos
		sb.WriteString(bodies[i])
		pos += len(bodies[i])
	}

	// Cross-reference table
	xrefOffset := pos
	xref := fmt.Sprintf("xref\n0 %d\n", totalObjs+1)
	xref += "0000000000 65535 f \n"
	for i := 1; i <= totalObjs; i++ {
		xref += fmt.Sprintf("%010d 00000 n \n", offsets[i])
	}
	xref += fmt.Sprintf("trailer\n<</Size %d /Root 1 0 R>>\nstartxref\n%d\n%%%%EOF\n", totalObjs+1, xrefOffset)

	sb.WriteString(xref)
	return []byte(sb.String())
}

// escapePDFString escapes parentheses in PDF string literals.
func escapePDFString(s string) string {
	s = strings.ReplaceAll(s, "\\", "\\\\")
	s = strings.ReplaceAll(s, "(", "\\(")
	s = strings.ReplaceAll(s, ")", "\\)")
	return s
}

// MinimalPDF returns a minimal single-page PDF with "Hello World" text.
func MinimalPDF() []byte { return MakePDF("Hello World") }

// MultiPagePDF returns a 3-page PDF with distinct text per page.
func MultiPagePDF() []byte { return MakePDF("Page One", "Page Two", "Page Three") }

// NonPDF returns plain text bytes that will fail PDF content-type detection.
func NonPDF() []byte { return []byte("This is not a PDF file.\n") }

// CorruptPDF returns bytes that start like a PDF but have invalid structure.
func CorruptPDF() []byte { return []byte("%PDF-1.4\n%%garbage data not valid pdf%%") }
