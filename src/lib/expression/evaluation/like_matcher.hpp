/**
 * Taken and modified from our sister project Hyrise (https://github.com/hyrise/hyrise)
 */
#pragma once

#include <string>
#include <string_view>
#include <type_traits>
#include <variant>
#include <vector>

namespace skyrise {

/**
 * Turns a SQL LIKE pattern (e.g., "%foo%bar_") into a matcher that decides whether a given string matches it.
 *
 * SQL LIKE wildcards:
 *   '%' matches any sequence of zero or more characters.
 *   '_' matches exactly one character.
 *
 * Common pattern shapes use direct string operations. Patterns containing multiple ordered substrings use repeated
 * substring searches, while all remaining patterns use a deterministic wildcard matcher with bounded runtime.
 */
class LikeMatcher {
 public:
  explicit LikeMatcher(const std::string& pattern);

  /**
   * Resolves the pattern to a concrete match function and passes it to the functor. The match function takes a
   * std::string_view and returns whether it matches (LIKE) or, if invert_results is true, does not match (NOT LIKE).
   *
   * Resolving once and reusing the returned function for a whole segment keeps the pattern analysis out of the
   * per-row loop.
   */
  template <typename Functor>
  void Resolve(const bool invert_results, const Functor& functor) const {
    std::visit(
        [&](const auto& pattern) {
          using PatternType = std::decay_t<decltype(pattern)>;

          if constexpr (std::is_same_v<PatternType, ExactlyEqualsPattern>) {
            functor([&pattern, invert_results](const std::string_view value) {
              return (value == pattern.string) != invert_results;
            });
          } else if constexpr (std::is_same_v<PatternType, StartsWithPattern>) {
            functor([&pattern, invert_results](const std::string_view value) {
              return value.starts_with(pattern.string) != invert_results;
            });
          } else if constexpr (std::is_same_v<PatternType, EndsWithPattern>) {
            functor([&pattern, invert_results](const std::string_view value) {
              return value.ends_with(pattern.string) != invert_results;
            });
          } else if constexpr (std::is_same_v<PatternType, ContainsPattern>) {
            functor([&pattern, invert_results](const std::string_view value) {
              return (value.find(pattern.string) != std::string_view::npos) != invert_results;
            });
          } else if constexpr (std::is_same_v<PatternType, MultipleContainsPattern>) {
            functor([&pattern, invert_results](const std::string_view value) {
              auto search_offset = size_t{0};
              for (const auto& substring : pattern.strings) {
                const auto match_offset = value.find(substring, search_offset);
                if (match_offset == std::string_view::npos) {
                  return invert_results;
                }
                search_offset = match_offset + substring.size();
              }
              return !invert_results;
            });
          } else {
            functor([&pattern, invert_results](const std::string_view value) {
              return MatchesWildcardPattern(pattern.pattern, value) != invert_results;
            });
          }
        },
        pattern_);
  }

 private:
  struct ExactlyEqualsPattern final {
    std::string string;
  };

  struct StartsWithPattern final {
    std::string string;
  };

  struct EndsWithPattern final {
    std::string string;
  };

  struct ContainsPattern final {
    std::string string;
  };

  struct MultipleContainsPattern final {
    std::vector<std::string> strings;
  };

  struct GenericPattern final {
    std::string pattern;
  };

  using PatternVariant = std::variant<ExactlyEqualsPattern, StartsWithPattern, EndsWithPattern, ContainsPattern,
                                      MultipleContainsPattern, GenericPattern>;

  static PatternVariant PatternStringToPatternVariant(const std::string& pattern);
  static bool MatchesWildcardPattern(std::string_view pattern, std::string_view value);

  PatternVariant pattern_;
};

}  // namespace skyrise
