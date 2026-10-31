#include "expression/evaluation/like_matcher.hpp"

#include <string>

#include <gtest/gtest.h>

namespace skyrise {

class LikeMatcherTest : public ::testing::Test {
 protected:
  // Resolves the matcher once and reports whether `value` matches `pattern` (or, if `invert`, does not match).
  static bool Matches(const std::string& pattern, const std::string& value, const bool invert = false) {
    const LikeMatcher matcher{pattern};
    bool result = false;
    matcher.Resolve(invert, [&](const auto& resolved_matcher) { result = resolved_matcher(value); });
    return result;
  }
};

TEST_F(LikeMatcherTest, ExactlyEquals) {
  // No wildcards: only the identical string matches.
  EXPECT_TRUE(Matches("hello", "hello"));
  EXPECT_FALSE(Matches("hello", "hell"));
  EXPECT_FALSE(Matches("hello", "helloo"));
  EXPECT_FALSE(Matches("hello", "Hello"));
  EXPECT_TRUE(Matches("", ""));
  EXPECT_FALSE(Matches("", "x"));
}

TEST_F(LikeMatcherTest, StartsWith) {
  EXPECT_TRUE(Matches("he%", "hello"));
  EXPECT_TRUE(Matches("he%", "he"));
  EXPECT_FALSE(Matches("he%", "h"));
  EXPECT_FALSE(Matches("he%", "ahe"));
}

TEST_F(LikeMatcherTest, EndsWith) {
  EXPECT_TRUE(Matches("%lo", "hello"));
  EXPECT_TRUE(Matches("%lo", "lo"));
  EXPECT_FALSE(Matches("%lo", "hell"));
  EXPECT_FALSE(Matches("%lo", "lox"));
}

TEST_F(LikeMatcherTest, Contains) {
  EXPECT_TRUE(Matches("%ell%", "hello"));
  EXPECT_TRUE(Matches("%ell%", "bell"));
  EXPECT_TRUE(Matches("%ell%", "ell"));
  EXPECT_FALSE(Matches("%ell%", "help"));
  // The pattern "%.%" collapses to a literal-substring search for ".", not a regex any-char match.
  EXPECT_TRUE(Matches("%.%", "a.b"));
  EXPECT_FALSE(Matches("%.%", "abc"));
}

TEST_F(LikeMatcherTest, SingleCharWildcard) {
  EXPECT_TRUE(Matches("h_llo", "hello"));
  EXPECT_TRUE(Matches("h_llo", "hallo"));
  EXPECT_FALSE(Matches("h_llo", "hllo"));
  EXPECT_FALSE(Matches("h_llo", "heello"));
}

TEST_F(LikeMatcherTest, GeneralWildcardPattern) {
  EXPECT_TRUE(Matches("%a%b%", "xaxbx"));
  EXPECT_TRUE(Matches("%a%b%", "ab"));
  EXPECT_FALSE(Matches("%a%b%", "ba"));
  EXPECT_TRUE(Matches("a%z", "abcz"));
  EXPECT_FALSE(Matches("a%z", "abc"));
  EXPECT_TRUE(Matches("a_%_z", "ab middle z"));
  EXPECT_FALSE(Matches("a_%_z", "az"));
}

TEST_F(LikeMatcherTest, TreatsNonLikePatternCharactersLiterally) {
  EXPECT_TRUE(Matches("a.c_", "a.cx"));
  EXPECT_FALSE(Matches("a.c_", "axcx"));
  EXPECT_FALSE(Matches("a.c_", "a.c"));
  EXPECT_TRUE(Matches(R"(^$\.*+?()[]{}|_)", R"(^$\.*+?()[]{}|x)"));
  EXPECT_FALSE(Matches(R"(^$\.*+?()[]{}|_)", R"(^$x.*+?()[]{}|x)"));
}

TEST_F(LikeMatcherTest, MultipleContains) {
  EXPECT_TRUE(Matches("%foo%bar%", "prefix foo middle bar suffix"));
  EXPECT_TRUE(Matches("%a%b%c%", "abc"));
  EXPECT_TRUE(Matches("%a%%b%", "a\nb"));
  EXPECT_FALSE(Matches("%foo%bar%", "bar before foo"));

  // Individual pattern parts consume distinct input characters and cannot overlap.
  EXPECT_TRUE(Matches("%aa%aa%", "aaaa"));
  EXPECT_FALSE(Matches("%aa%aa%", "aaa"));
}

TEST_F(LikeMatcherTest, WildcardOnlyAndRepeatedAnyChars) {
  EXPECT_TRUE(Matches("%", ""));
  EXPECT_TRUE(Matches("%", "anything"));
  EXPECT_TRUE(Matches("%%", "anything"));
  EXPECT_TRUE(Matches("%%%", ""));
  EXPECT_TRUE(Matches("he%%", "hello"));
  EXPECT_TRUE(Matches("%%lo", "hello"));
  EXPECT_TRUE(Matches("%%ell%%", "hello"));
}

TEST_F(LikeMatcherTest, WildcardsMatchLineBreaksAndNullBytes) {
  EXPECT_TRUE(Matches("%", "first\nsecond"));
  EXPECT_TRUE(Matches("_", "\n"));
  EXPECT_TRUE(Matches("_", "\r"));
  EXPECT_TRUE(Matches("a%b", "a\nb"));
  EXPECT_TRUE(Matches("a_b", "a\rb"));

  const auto string_with_null = std::string{"a\0b", 3};
  EXPECT_TRUE(Matches("%", string_with_null));
  EXPECT_TRUE(Matches("a_b", string_with_null));
  EXPECT_TRUE(Matches("a%b", string_with_null));
}

TEST_F(LikeMatcherTest, AdversarialPatternsHaveBoundedRuntime) {
  // Backtracking regex implementations can fail or require exponential work for these non-matching inputs.
  EXPECT_FALSE(Matches("%a%a%a%b%", std::string(32, 'a')));
  EXPECT_FALSE(Matches("a%a%a%a%a%a%a%a%a%a%a%a%a%a%a%a%b", std::string(256, 'a')));
}

TEST_F(LikeMatcherTest, Invert) {
  EXPECT_FALSE(Matches("he%", "hello", /*invert=*/true));
  EXPECT_TRUE(Matches("he%", "ahe", /*invert=*/true));
  EXPECT_TRUE(Matches("%ell%", "help", /*invert=*/true));
  EXPECT_FALSE(Matches("h_llo", "hallo", /*invert=*/true));
  EXPECT_FALSE(Matches("%foo%bar%", "foo then bar", /*invert=*/true));
  EXPECT_TRUE(Matches("%foo%bar%", "bar then foo", /*invert=*/true));
}

}  // namespace skyrise
