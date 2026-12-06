# CANedge FW 01.09 sample log

`00000001.MF4` is an unfinalized log from a CANedge with firmware 01.09.01, as written to the SD card. The firmware
splits frames into one channel group per frame type (`CAN1_Rx`, `CAN1_Rx_IDE`, ...) and stores the bus channel and
IDE flag as virtual channels. The frame timing is real; the IDs and payloads are synthetic and decode with
`sample.dbc`.

| Group | Frames | IDs |
|-------|--------|-----|
| `CAN1_Rx` | 1605 | 0x100, 0x101 |
| `CAN1_Rx_IDE` | 518 | 0x18FF0010 |
| `CAN9_Rx` | 320 | 0x100, 0x101 |
