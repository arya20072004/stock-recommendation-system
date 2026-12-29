# Blind test of the AI news review (`flag_test_v1`)

Written on 29 Dec 2026, before any test article was published. The rules, stocks, dates and hashes are in
`flag_test_v1.json`; the code refuses to continue if any of them changes. Results are reported whatever they show.

## Questions

1. When the AI raises a flag, how often is it right? (precision)
2. How much real trouble does it miss? (recall)
3. Is it better than a simple keyword search?
4. Are its citations accurate?

This tests what the AI reads and says. It does not test whether avoiding flagged stocks makes money.

## What is tested

| | |
|---|---|
| AI | `news_v1` exactly as it runs each night (Groq `openai/gpt-oss-120b`), hash `a0722795ba60e347` |
| Baseline | `keywords_v1`, one word list per kind of trouble, hash `8d4d6c6e78f21f3c` |
| Articles | Published 30 Dec 2026 to 26 Jan 2027 (IST), headline and summary as stored |
| Stocks | All 72 BUYs of the 29 Dec 2026 call sheet, and 100 others drawn at random (seed 20261229) |

The baseline was written and adjusted once on articles from before 29 Dec 2026, like the AI's prompt. The stock list stays
fixed even when calls change. The nightly run reads current BUYs; `flag_test.py read` has the AI read the rest, up to 12
requests a night, after the site's own review.

## Drawing the articles

Real trouble is rare (about 1 article in 20 was flagged in the first run), so a plain random draw would contain almost
none. After the window closes, articles are drawn at random from three groups:

| Group | At most |
|---|---|
| Flagged by the AI | 80 |
| Not flagged, but found by the keywords | 60 |
| Neither | 100 |

Each result is weighted back to every article the AI read. Articles without a verified AI answer cannot be drawn; how
many there were is reported.

## People

- **Two readers** answer every article alone, from the same headline and summary the AI saw, with the same definitions.
  Their page does not show the AI's answer, the keyword result, the group, or that groups exist. Each gets a different order.
- Readers must not be whoever wrote the prompt or keywords, and must not look at the red flags on the site meanwhile.
- Agreement (Cohen's kappa) is measured on these first answers. Then the readers settle their differences together, and
  the settled answer counts as the truth.
- **Only after that** they check each AI flag: does the quote itself report the trouble, and is everything in the AI's
  sentence supported by the article? A citation counts as right only if both readers say yes to both.

Answers are stored once and cannot be replaced.

## What is reported

- **Main result:** precision, recall and F1 at article level for the AI and the keywords, and the difference.
  "Right" means the readers found any of the five kinds of trouble in that article.
- Also: right kind of trouble; right per stock and kind (what a user sees); precision for BUYs and others; citation
  accuracy; reader agreement; trouble found where nothing fired.
- Ranges are 95% intervals. For the main result whole stocks are redrawn 2,000 times, because several articles often
  report one event.
- The AI is called better than the keywords on a measure only if the range of the difference leaves out zero.

## Limits, known in advance

- **It is small.** About 30 to 60 flagged articles are expected, so precision will carry a range of roughly 10 to 20 points
  either way.
- **Recall is the weakest number.** One miss in the "neither" group stands for many articles.
- Readers judge the headline and summary. Trouble mentioned only in the full article counts as missed by nobody.
- One month, one news collection, and stocks that make the news. It says little about small companies nobody writes about.
- The 100 other stocks are read in larger batches than the BUYs, which could change the AI's answers slightly.
- Readers may recognise an article from the site or the news.

## Steps

| When | Who | Step |
|---|---|---|
| Now | Two readers | Practice round: `labels_1.html` and `labels_2.html` in `saved_experiments/flag_test/pilot/`, 24 old articles. Talk through the differences. It never counts. |
| 30 Dec to 26 Jan | Nightly job | `flag_test.py read` (step 8). Nobody needs to do anything. |
| From 27 Jan, once `read` says finished | Whoever runs the PC | `flag_test.py draw` makes a page for each reader |
| Then | Two readers, alone | Answer every article (up to 240, about 1.5 to 2 hours) and send back the file |
| Then | Both readers | Settle differences, then check citations |
| Last | Whoever runs the PC | `flag_test.py score` |

Whoever runs the PC should not be a reader: `sample.json` holds the AI's answers. If the practice round shows that a
definition is unclear, the wording shown to readers may be made clearer before 27 Jan, and the change is noted here.
