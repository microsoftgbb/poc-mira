# Documentation maintenance

- Keep the top-level README concise and preserve its parameterized, reusable
  setup guidance.
- Maintain public video links in the README's **Videos** section. Use descriptive,
  accessible link text based on verified publisher metadata and canonical URLs
  without tracking parameters.
- Do not infer video contents or timestamps from titles alone. If metadata is
  unavailable, use neutral labels and report the limitation.
- For documentation-only changes, check Markdown, link targets, and
  `git diff --check`; application builds are not required.
