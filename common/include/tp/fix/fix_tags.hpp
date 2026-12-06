#pragma once
// FIX 4.4 tag numbers used by the exchange and broker (same set as the Java FixTags).

namespace tp::fix::tag {

// header / session
inline constexpr int BeginString = 8, BodyLength = 9, CheckSum = 10, MsgSeqNum = 34, MsgType = 35, PossDupFlag = 43,
                     SenderCompID = 49, SendingTime = 52, TargetCompID = 56, OrigSendingTime = 122;
inline constexpr int BeginSeqNo = 7, EndSeqNo = 16, NewSeqNo = 36, Text = 58, EncryptMethod = 98, HeartBtInt = 108,
                     TestReqID = 112, GapFillFlag = 123, ResetSeqNumFlag = 141;

// application
inline constexpr int Account = 1, AvgPx = 6, ClOrdID = 11, CumQty = 14, ExecID = 17, LastPx = 31, LastQty = 32,
                     OrderID = 37, OrderQty = 38, OrdStatus = 39, OrdType = 40, OrigClOrdID = 41, Price = 44, Side = 54,
                     Symbol = 55, TimeInForce = 59, TransactTime = 60, CxlRejReason = 102, ExecType = 150,
                     LeavesQty = 151, CxlRejResponseTo = 434;

// user-defined: the exchange's own processing time for the order, in nanoseconds
inline constexpr int ExchangeProcessingNanos = 9001;

} // namespace tp::fix::tag
