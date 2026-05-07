package com.udacity.webcrawler;

import com.udacity.webcrawler.json.CrawlResult;
import com.udacity.webcrawler.parser.PageParser;
import com.udacity.webcrawler.parser.PageParserFactory;

import javax.inject.Inject;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RecursiveAction;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

final class ParallelWebCrawler implements WebCrawler {

  private final Clock clock;
  private final PageParserFactory parserFactory;
  private final Duration timeout;
  private final int popularWordCount;
  private final int maxDepth;
  private final List<Pattern> ignoredUrls;
  private final ForkJoinPool pool;

  // ✅ shared mutable state (must be here)
  private Instant deadline;
  private Set<String> visitedUrls;
  private Map<String, AtomicInteger> wordCounts;

  @Inject
  ParallelWebCrawler(
      Clock clock,
      PageParserFactory parserFactory,
      @Timeout Duration timeout,
      @PopularWordCount int popularWordCount,
      @MaxDepth int maxDepth,
      @IgnoredUrls List<Pattern> ignoredUrls,
      @TargetParallelism int threadCount
  ) {
    this.clock = clock;
    this.parserFactory = parserFactory;
    this.timeout = timeout;
    this.popularWordCount = popularWordCount;
    this.maxDepth = maxDepth;
    this.ignoredUrls = ignoredUrls;
    this.pool = new ForkJoinPool(Math.min(threadCount, getMaxParallelism()));
  }

  private final class CrawlTask extends RecursiveAction {
	private static final long serialVersionUID = 1L;
    private final String url;
    private final int depth;

    private CrawlTask(String url, int depth) {
      this.url = url;
      this.depth = depth;
    }

    @Override
    protected void compute() {

      // stop conditions
      if (depth == 0 || clock.instant().isAfter(deadline)) return;

      for (Pattern pattern : ignoredUrls) {
        if (pattern.matcher(url).matches()) return;
      }

      // visit-once rule (thread-safe)
      if (!visitedUrls.add(url)) return;

      PageParser.Result result = parserFactory.get(url).parse();

      // merge word counts
      result.getWordCounts().forEach(
          (word, count) ->
              wordCounts
                  .computeIfAbsent(word, k -> new AtomicInteger())
                  .addAndGet(count)
      );

      // spawn subtasks
      List<CrawlTask> subtasks =
          result.getLinks().stream()
              .map(link -> new CrawlTask(link, depth - 1))
              .collect(Collectors.toList());

      invokeAll(subtasks);
    }
  }

  @Override
  public CrawlResult crawl(List<String> startingUrls) {
	if(startingUrls.isEmpty() || maxDepth == 0) {
		return new CrawlResult.Builder().setWordCounts(Map.of()).setUrlsVisited(0).build();
	}
    deadline = clock.instant().plus(timeout);
    visitedUrls = ConcurrentHashMap.newKeySet();
    wordCounts = new ConcurrentHashMap<>();

    List<CrawlTask> tasks =
        startingUrls.stream()
            .map(url -> new CrawlTask(url, maxDepth))
            .collect(Collectors.toList());

    RecursiveAction.invokeAll(tasks);

    Map<String, Integer> finalCounts =
        wordCounts.entrySet().stream()
            .collect(Collectors.toMap(
                Map.Entry::getKey,
                e -> e.getValue().get()
            ));

    return new CrawlResult.Builder()
        .setWordCounts(finalCounts.isEmpty()?Map.of():WordCounts.sort(finalCounts, popularWordCount))
        .setUrlsVisited(visitedUrls.size())
        .build();
  }

  @Override
  public int getMaxParallelism() {
    return Runtime.getRuntime().availableProcessors();
  }
}