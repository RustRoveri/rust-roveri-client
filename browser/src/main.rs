use crossbeam_channel::{select_biased, Receiver, Sender};
use eframe::egui;
use eframe::App;
use log::info;
use queues::CircularBuffer;
use queues::IsQueue;
use rust_roveri_api::ClientCommand;
use rust_roveri_api::{
    FloodId, FragmentId, GuiMessage, ContentAddress, SessionId,
};
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use wg_2024::network::{NodeId, SourceRoutingHeader};
use wg_2024::packet::{
    Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
    FRAGMENT_DSIZE,
};
use crossbeam_channel::unbounded;
use browser::browser::Browser;
use client::client::Client;

fn main() {
    let options = eframe::NativeOptions::default();

    // Create browser
    let (message_sender_tx, message_sender_rx) = unbounded();
    let (message_receiver_tx, message_receiver_rx) = unbounded();
    let browser = Browser::new(message_sender_tx, message_receiver_rx);

    // Create client
    const CLIENT_ID: u8 = 70;
    let (packet_recv_tx_client, packet_recv_rx_client) = unbounded::<Packet>();
    let (command_recv_tx_client, command_recv_rx_client) = unbounded::<ClientCommand>();
    let client = Client::new(
        CLIENT_ID,
        packet_recv_rx_client,
        command_recv_rx_client,
        message_sender_rx,
        message_receiver_tx
    );

    eframe::run_native(
        "Browser",
        options,
        Box::new(|cc| {
            Ok(Box::new(browser))
        }),
    );
}
