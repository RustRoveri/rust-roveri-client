use crate::browser::egui::CentralPanel;
use crate::browser::egui::Color32;
use crate::browser::egui::Image;
use crate::browser::egui::Key;
use crate::browser::egui::Pos2;
use crossbeam_channel::{select_biased, Receiver, Sender};
use eframe::egui;
use eframe::App;
use log::info;
use postcard::{from_bytes, to_allocvec};
use queues::CircularBuffer;
use queues::IsQueue;
use rust_roveri_api::ClientCommand;
use rust_roveri_api::ContentRequest;
use rust_roveri_api::ContentResponse;
use rust_roveri_api::ContentType;
use rust_roveri_api::ServerType;
use rust_roveri_api::{ContentId, FloodId, FragmentId, GuiMessage, SessionId};
use std::collections::hash_map::Entry;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::thread;
use std::time::Duration;
use wg_2024::network::{NodeId, SourceRoutingHeader};
use wg_2024::packet::{
    Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
    FRAGMENT_DSIZE,
};
use regex::Regex;
use crate::browser::egui::Label;
use crate::browser::egui::RichText;

const ROOVERI_LOGO: &[u8] = include_bytes!("../../resources/rooveri.png");

enum BrowserState {
    Idle,
    Loading,
    Error(String),
    Showing(
        // The current server we are showing
        NodeId,
        // The current content we are showing
        ContentResponse,
    ),
}

type Url = (NodeId, ContentId);

pub struct Browser {
    message_sender: Sender<GuiMessage>,
    message_receiver: Receiver<GuiMessage>,
    query: String,
    state: BrowserState,
    undo_stack: Vec<String>,
}

const BUFFER_LEN: usize = 1024;

impl Browser {
    pub fn new(message_sender: Sender<GuiMessage>, message_receiver: Receiver<GuiMessage>) -> Self {
        Self {
            message_sender,
            message_receiver,
            //message_queue: CircularBuffer::new(BUFFER_LEN),
            query: String::new(),
            state: BrowserState::Idle,
            undo_stack: Vec::new(),
        }
    }

    fn send_request(&mut self) -> BrowserState {
        let Some((id, address)) = self.query.split_once('/') else {
            return BrowserState::Error(
                "Malformed address, the address should be formatted like this <NodeId>/<ContentId>"
                .to_string()
            );
        };

        let Ok(id) = id.parse::<u8>() else {
            return BrowserState::Error(format!("<NodeId> {} is not between the u8 range", id));
        };

        let Ok(address) = to_allocvec(address) else {
            return BrowserState::Error(
                "Could not serialize the specified <ContentId>".to_string(),
            );
        };

        self.message_sender.send((id, address));
        BrowserState::Loading
    }

    fn handle_response(&mut self, sender: NodeId, response: Vec<u8>) -> BrowserState {
        if let Ok(response) = from_bytes::<ContentResponse>(&response) {
            BrowserState::Showing(sender, response)
        } else {
            BrowserState::Error(format!(
                "Malformed response received by <NodeId> {}",
                sender
            ))
        }
    }
}

impl App for Browser {
    fn update(&mut self, ctx: &egui::Context, frame: &mut eframe::Frame) {
        // Read a message
        if let Ok((sender, response)) = self.message_receiver.try_recv() {
            self.state = self.handle_response(sender, response);
        }

        // Draw
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.horizontal(|ui| {
                if ui.button("Prev").clicked() {
                }
                if ui.button("Next").clicked() {
                }
                ui.text_edit_singleline(&mut self.query);
                if ctx.input(|i| i.key_pressed(Key::Enter)) || ui.button("Search").clicked() {
                    self.state = self.send_request();
                    self.undo_stack.push(self.query.clone());
                }
            });

            ui.separator();

            let mut next_state = None;

            match &self.state {
                BrowserState::Idle => {
                    ui.heading("Welcome");
                }

                BrowserState::Loading => {
                    ui.spinner();
                }

                BrowserState::Error(message) => {
                    ui.heading("Error");
                    ui.label(message);
                }

                BrowserState::Showing(server, content) => match content {
                    // Showing list the server text/media files
                    ContentResponse::List(addresses) => {
                        for address in addresses {
                            if ui.link(address).clicked() {
                                self.query = query(*server, address);
                                self.message_sender
                                    .send((*server, address.as_bytes().to_vec()));
                                next_state = Some(BrowserState::Loading);
                            }
                        }
                    }

                    // Show text/media content
                    ContentResponse::Content(address, content_type, content) => {
                        match content_type {
                            ContentType::Text => {
                    println!("CIAOOOOOOOOOOOOOOOOOOO");
                                // Parse text file
                                let re = Regex::new(r"\[\d+/\S+\]").unwrap();
                                let haystack = String::from_utf8(content.to_vec()).unwrap();
                                let mut text_start = 0;
                                ui.horizontal_wrapped(|ui| {
                                    for needle in re.find_iter(&haystack) {
                                        ui.label(&haystack[text_start..needle.start()]);
                                        if ui.link(needle.as_str()).clicked() {
                                            self.query = query(*server, address);
                                            self.message_sender
                                                .send((*server, address.as_bytes().to_vec()));
                                            next_state = Some(BrowserState::Loading);
                                        }
                                        text_start = needle.end();
                                    }
                                });
                            }

                            ContentType::Image => todo!("Image format not supported"),

                            ContentType::Audio => todo!("Audio format not supported"),
                        }
                    }

                    // Display an error message
                    ContentResponse::ContentNotFound(address) => {
                        next_state = Some(BrowserState::Error("404 Content not found".to_string()))
                    }
                },
            }

            // Set next state
            if let Some(state) = next_state {
                self.state = state;
            }
        });
    }
}

fn query(server: NodeId, address: &String) -> String {
    format!("{}/{}", server, address)
}
