# interesting-go-code-snippets
This repository is to publish interesting code written by me for different projects. 

## Concurrency
### Producer Consumer
This is an example where a channel is used between a producer and consumer. The files are prepared by "prepareFiles" and putted on the channel. "uploadFiles" receives them via the channel and uploads the to the thirdparty API. This is an interesting solution if you want to decouple the preparation and the uploading proces of a file.
