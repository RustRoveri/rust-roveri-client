use client::client::AppMessage;
use client::client::Client;
use crossbeam_channel::unbounded;
use eframe::egui;
use rust_roveri::RustRoveri;
use rust_roveri_api::ClientCommand;
use rust_roveri_api::{FloodId, FragmentId, FragmentIndex, SessionId};
use std::collections::HashMap;
use std::thread;
use wg_2024::controller::DroneCommand;
use wg_2024::controller::DroneEvent;
use wg_2024::drone::Drone;
use wg_2024::network::{NodeId, SourceRoutingHeader};
use wg_2024::packet::{
    Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
    FRAGMENT_DSIZE,
};

fn main() {
    const CLIENT_ID: NodeId = 70;
    const DRONE_1_ID: NodeId = 71;

    // Create client
    let (packet_recv_tx, packet_recv_rx) = unbounded::<Packet>();
    let (command_recv_tx, command_recv_rx) = unbounded::<ClientCommand>();
    let (message_recv_tx, message_recv_rx) = unbounded::<AppMessage>();
    let mut client = Client::new(CLIENT_ID, packet_recv_rx, command_recv_rx, message_recv_rx);
    let handle = thread::spawn(move || {
        client.run();
    });

    // Create drone 1
    let (controller_send_tx_1, _controller_send_rx_1) = unbounded::<DroneEvent>();
    let (controller_recv_tx_1, controller_recv_rx_1) = unbounded::<DroneCommand>();
    let (packet_recv_tx_1, packet_recv_rx_1) = unbounded::<Packet>();
    let packet_send_1 = HashMap::new();

    // Spawn drone 1
    let mut drone_1 = RustRoveri::new(
        DRONE_1_ID,
        controller_send_tx_1,
        controller_recv_rx_1,
        packet_recv_rx_1,
        packet_send_1,
        0.0,
    );
    let handle_1 = thread::spawn(move || drone_1.run());

    let _ = command_recv_tx.send(ClientCommand::AddDrone(DRONE_1_ID, packet_recv_tx_1));
    let _ = command_recv_tx.send(ClientCommand::Crash);
    let _ = handle.join();

    let options = eframe::NativeOptions::default();
    eframe::run_native(
        "Hello, Egui!",
        options,
        Box::new(|_cc| Ok(Box::new(Browser::default()))),
    );
}

struct Browser {
    address: String,
}

impl Default for Browser {
    fn default() -> Self {
        Self {
            address: String::new(),
        }
    }
}

impl eframe::App for Browser {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        // Create the main GUI layout
        let window_width = ctx.screen_rect().width() - 20.0;
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.add_sized([window_width, 20.0], egui::TextEdit::singleline(&mut self.address));
        });
    }
}
