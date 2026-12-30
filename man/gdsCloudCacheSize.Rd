\name{gdsCloudCacheSize}
\alias{gdsCloudCacheSize}
\alias{gdsCloudCacheClear}
\alias{gdsCloudCacheInfo}
\title{Cache Control for Cloud GDS Access}
\description{
    Manage the block cache used for cloud storage access.
}
\usage{
gdsCloudCacheSize(size_mb=64)
gdsCloudCacheClear()
gdsCloudCacheInfo(verbose=TRUE)
}
\arguments{
    \item{size_mb}{default cache size in megabytes for new cloud streams}
    \item{verbose}{if \code{TRUE}, print cache statistics to the console}
}
\details{
    Cloud GDS access uses an LRU block cache (1 MB blocks) to minimize
    HTTP requests. The default cache size is 64 MB per stream.

    If a file is read with multiple threads (e.g., the argument
    \code{nthread} of \code{seqGetData()} in the SeqArray package), each
    additional thread has its own connection, and all threads use the block
    cache of the file, so a block is downloaded once. The cache holds at
    least two blocks for each thread. The connections are kept for the next
    reading until the file is closed.

    \code{gdsCloudCacheSize} sets the default cache size for
    subsequently opened streams (the same setting as the
    \code{cache_size} option of \code{\link{gdsCloudOptions}}).

    \code{gdsCloudCacheClear} frees cached data.

    \code{gdsCloudCacheInfo} prints cache statistics: the number of open
    cloud streams, cache hits and misses summed over the open streams, and
    the number of requests that were retried after a transient failure
    (see \code{\link{gdsCloudOptions}}).
}
\value{
    \code{gdsCloudCacheSize}: the new cache size (invisible).
    \code{gdsCloudCacheClear}: none (invisible).
    \code{gdsCloudCacheInfo}: a list with cache statistics (invisible).
}
\seealso{
    \code{\link{gdsCloudOpen}}, \code{\link{gdsCloudOptions}}
}
\examples{
# Increase cache to 128 MB
gdsCloudCacheSize(128)

# Show cache info
gdsCloudCacheInfo()
}
\keyword{GDS}
\keyword{cloud}
