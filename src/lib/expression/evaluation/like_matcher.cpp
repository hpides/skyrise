/**
 * Taken and modified from our sister project Hyrise (https://github.com/hyrise/hyrise)
 */
#include "like_matcher.hpp"

#include <cstdint>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace skyrise {

namespace {

// A LIKE pattern is tokenized into literal runs and wildcards so that common pattern shapes can be recognized. Runs of
// '%' are collapsed because multiple adjacent any-character wildcards are equivalent to one.
enum class Wildcard : std::uint8_t { kSingleChar /* '_' */, kAnyChars /* '%' */ };
using PatternToken = std::variant<std::string, Wildcard>;
using PatternTokens = std::vector<PatternToken>;

bool IsAnyChars(const PatternToken& token) {
  return std::holds_alternative<Wildcard>(token) && std::get<Wildcard>(token) == Wildcard::kAnyChars;
}

bool IsLiteral(const PatternToken& token) { return std::holds_alternative<std::string>(token); }

PatternTokens PatternStringToTokens(const std::string& pattern) {
  PatternTokens tokens;
  std::string literal;

  for (const char character : pattern) {
    if (character != '%' && character != '_') {
      literal += character;
      continue;
    }

    if (!literal.empty()) {
      tokens.emplace_back(std::move(literal));
      literal.clear();
    }

    if (character == '%' && !tokens.empty() && IsAnyChars(tokens.back())) {
      continue;
    }
    tokens.emplace_back(character == '%' ? Wildcard::kAnyChars : Wildcard::kSingleChar);
  }

  if (!literal.empty()) {
    tokens.emplace_back(std::move(literal));
  }

  return tokens;
}

}  // namespace

LikeMatcher::LikeMatcher(const std::string& pattern) : pattern_(PatternStringToPatternVariant(pattern)) {}

LikeMatcher::PatternVariant LikeMatcher::PatternStringToPatternVariant(const std::string& pattern) {
  const auto tokens = PatternStringToTokens(pattern);

  if (tokens.empty()) {
    return ExactlyEqualsPattern{.string = {}};
  }
  if (tokens.size() == 1 && IsLiteral(tokens[0])) {
    return ExactlyEqualsPattern{.string = std::get<std::string>(tokens[0])};
  }
  if (tokens.size() == 2 && IsLiteral(tokens[0]) && IsAnyChars(tokens[1])) {
    return StartsWithPattern{.string = std::get<std::string>(tokens[0])};
  }
  if (tokens.size() == 2 && IsAnyChars(tokens[0]) && IsLiteral(tokens[1])) {
    return EndsWithPattern{.string = std::get<std::string>(tokens[1])};
  }
  if (tokens.size() == 3 && IsAnyChars(tokens[0]) && IsLiteral(tokens[1]) && IsAnyChars(tokens[2])) {
    return ContainsPattern{.string = std::get<std::string>(tokens[1])};
  }

  // Patterns of the form '%foo%bar%' can be evaluated as ordered substring searches without backtracking.
  if (IsAnyChars(tokens.front()) && IsAnyChars(tokens.back())) {
    auto substrings = std::vector<std::string>{};
    substrings.reserve(tokens.size() / 2);
    auto expect_any_chars = true;
    auto is_multiple_contains_pattern = true;

    for (const auto& token : tokens) {
      if (expect_any_chars) {
        if (!IsAnyChars(token)) {
          is_multiple_contains_pattern = false;
          break;
        }
      } else if (IsLiteral(token)) {
        substrings.emplace_back(std::get<std::string>(token));
      } else {
        is_multiple_contains_pattern = false;
        break;
      }
      expect_any_chars = !expect_any_chars;
    }

    if (is_multiple_contains_pattern) {
      return MultipleContainsPattern{.strings = std::move(substrings)};
    }
  }

  return GenericPattern{.pattern = pattern};
}

bool LikeMatcher::MatchesWildcardPattern(const std::string_view pattern, const std::string_view value) {
  auto pattern_offset = size_t{0};
  auto value_offset = size_t{0};
  auto last_any_chars_offset = std::string_view::npos;
  auto value_offset_after_any_chars = size_t{0};

  // If a literal or '_' cannot be matched, retry the suffix after the most recent '%' with that wildcard consuming one
  // more character. This avoids recursion and guarantees bounded polynomial runtime.
  while (value_offset < value.size()) {
    if (pattern_offset < pattern.size() &&
        (pattern[pattern_offset] == '_' || pattern[pattern_offset] == value[value_offset])) {
      ++pattern_offset;
      ++value_offset;
    } else if (pattern_offset < pattern.size() && pattern[pattern_offset] == '%') {
      last_any_chars_offset = pattern_offset;
      ++pattern_offset;
      value_offset_after_any_chars = value_offset;
    } else if (last_any_chars_offset != std::string_view::npos) {
      pattern_offset = last_any_chars_offset + 1;
      ++value_offset_after_any_chars;
      value_offset = value_offset_after_any_chars;
    } else {
      return false;
    }
  }

  while (pattern_offset < pattern.size() && pattern[pattern_offset] == '%') {
    ++pattern_offset;
  }
  return pattern_offset == pattern.size();
}

}  // namespace skyrise
