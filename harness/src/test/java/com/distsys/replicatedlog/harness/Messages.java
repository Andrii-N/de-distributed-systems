package com.distsys.replicatedlog.harness;

import java.util.List;
import java.util.stream.LongStream;

import com.distsys.replicatedlog.common.Message;

/** Small list views of messages for assertions and failure messages */
final class Messages {

    private Messages() {
    }

    static List<Long> ids(List<Message> messages) {
        return messages.stream().map(Message::getId).toList();
    }

    static List<String> texts(List<Message> messages) {
        return messages.stream().map(Message::getText).toList();
    }

    /** [1, 2, ..., k]: what a node that holds k messages in total order lists */
    static List<Long> prefix(int k) {
        return LongStream.rangeClosed(1, k).boxed().toList();
    }
}
