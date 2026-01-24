package filter

import (
	"fmt"
	"regexp"
	"strings"
)

type Filter struct {
	excludes []bool
	regexps  []*regexp.Regexp
}

func New() *Filter {
	return &Filter{}
}

func (f *Filter) Exclude(path string) bool {
	if len(f.regexps) == 0 {
		return false
	}
	if len(path) == 0 {
		return false
	}

	// Fix to ensure pattern with leading '/' matches a relative path
	// E.g. -exclude '/.*' should match '.git'
	if path[0] != '/' {
		path = fmt.Sprintf("/%s", path)
	}

	excluded := false

	for i, regex := range f.regexps {
		if regex.MatchString(path) {
			excluded = f.excludes[i]
		}
	}

	return excluded
}

func (f *Filter) String() string {
	filters := make([]string, 0, len(f.regexps))
	for i, regex := range f.regexps {
		modifier := "include"
		if f.excludes[i] {
			modifier = "exclude"
		}
		filters = append(filters, fmt.Sprintf("%s:%s", modifier, regex))
	}
	return fmt.Sprintf("%v", filters)
}

type filterFlag struct {
	exclude bool
	filter  *Filter
}

func (f *Filter) IncludeFlag() *filterFlag {
	return &filterFlag{
		exclude: false,
		filter:  f,
	}
}

func (f *Filter) ExcludeFlag() *filterFlag {
	return &filterFlag{
		exclude: true,
		filter:  f,
	}
}

func (f filterFlag) String() string {
	if f.filter == nil {
		return ""
	}
	return f.filter.String()
}

func (f *filterFlag) Set(value string) error {
	regex, err := compile(value)
	if err != nil {
		return err
	}
	f.filter.excludes = append(f.filter.excludes, f.exclude)
	f.filter.regexps = append(f.filter.regexps, regex)
	return nil
}

func compile(pattern string) (*regexp.Regexp, error) {
	pattern = fmt.Sprintf("(?i)^\\Q%s\\E$", strings.ReplaceAll(pattern, "*", "\\E.*\\Q"))
	return regexp.Compile(pattern)
}
