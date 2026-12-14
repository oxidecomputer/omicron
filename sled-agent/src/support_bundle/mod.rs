// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

pub mod logs;
pub mod storage;

/// Buffer size for a `ReaderStream` used to send a file to an HTTP client.
const STREAM_READ_BUF_BYTES: usize = 64 * 1024;
